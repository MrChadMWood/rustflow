//! Exhaustive command interleavings on the in-memory store.
//!
//! Two workers and a controller act on a two-task run (`child` after
//! `parent`). Every sequence of commands up to a fixed depth is explored and
//! the protocol invariants are checked after every step, so a decision that
//! is only wrong in some order of claim, completion, expiry, cancellation and
//! replay cannot hide behind the orders the scripted cases happen to use.

use flow_engine::*;
use flow_model::identity::blob_digest;
use flow_model::native_task::{InvocationId, LossPolicy, OutcomeStatus, Receipt, Rejection};
use flow_store_api::memory::MemoryStore;
use flow_store_api::{EdgeKind, InvocationState, TriggerRule};
use std::collections::BTreeMap;

const LEASE: u32 = 1_000;
const OPS: usize = 10;

#[derive(Clone)]
struct World {
    store: MemoryStore,
    run: Submitted,
    workers: [String; 2],
    /// Latest admission of each worker.
    holding: [Option<Admission>; 2],
    /// Every admission ever granted, per task, in order.
    admitted: BTreeMap<String, Vec<Admission>>,
    /// Every envelope ever accepted, with the receipt it was given.
    accepted: Vec<(Envelope, Receipt)>,
    cancelled_parent: bool,
    commits: u32,
}

fn task(name: &str, loss_policy: LossPolicy) -> TaskSpec {
    TaskSpec {
        task: name.into(),
        definition: blob_digest(name.as_bytes()),
        inputs: blob_digest(b"inputs"),
        outputs: Vec::new(),
        loss_policy,
        queue: "default".into(),
        trigger_rule: TriggerRule::AllSuccess,
        retry: Some(RetryPolicy::fixed(1, 10)),
        deadline_at_ms: None,
        attempt_timeout_ms: None,
        after: Vec::new(),
        writes: Vec::new(),
        once: false,
        checkpoint: None,
    }
}

impl World {
    fn new(loss_policy: LossPolicy) -> Self {
        let store = MemoryStore::initialize("deployment");
        let mut engine = Engine::open(store.clone()).unwrap();
        let mut child = task("child", loss_policy);
        child.after = vec![EdgeSpec {
            predecessor: "parent".into(),
            kind: EdgeKind::Control,
            slot: None,
            parameter: None,
            optional: false,
            binding: 0,
        }];
        let plan = PlanSpec::new(vec![child, task("parent", loss_policy)]);
        let request = RunRequest {
            run: Some("run".into()),
            parameters: blob_digest(b"parameters"),
            deadline_at_ms: None,
            max_running: None,
            context: None,
        };
        let run = engine.submit(&plan, &request).unwrap();
        let workers = [
            engine.register_worker("a", "host").unwrap(),
            engine.register_worker("b", "host").unwrap(),
        ];
        Self {
            store,
            run,
            workers,
            holding: [None, None],
            admitted: BTreeMap::new(),
            accepted: Vec::new(),
            cancelled_parent: false,
            commits: 0,
        }
    }

    fn fork(&self) -> Self {
        Self {
            store: self.store.fork(),
            ..self.clone()
        }
    }

    fn id(&self, task: &str) -> InvocationId {
        InvocationId {
            run: self.run.run.clone(),
            revision: self.run.revision.clone(),
            task: task.into(),
        }
    }

    fn state(&self, engine: &mut Engine<MemoryStore>, task: &str) -> InvocationState {
        engine
            .explain(&self.id(task), "observer")
            .unwrap()
            .unwrap()
            .invocation
            .state
    }

    fn claim(&mut self, engine: &mut Engine<MemoryStore>, worker: usize) {
        let before = ["child", "parent"].map(|task| self.state(engine, task));
        let Some(admission) = engine
            .claim(&self.workers[worker], &Selector::default(), LEASE)
            .unwrap()
        else {
            return;
        };
        let name = admission.invocation.id.task.clone();
        let was = before[usize::from(name == "parent")];
        assert!(was.is_claimable(), "{name} admitted from {was:?}");
        if name == "child" {
            assert_eq!(
                before[1],
                InvocationState::Succeeded,
                "child ran without its parent's success"
            );
        } else {
            assert!(!self.cancelled_parent, "a cancelled task was admitted");
        }
        let history = self.admitted.entry(name).or_default();
        assert!(
            history
                .last()
                .is_none_or(|last| last.fence.epoch < admission.fence.epoch)
        );
        history.push(admission.clone());
        self.holding[worker] = Some(admission);
    }

    fn complete(&mut self, engine: &mut Engine<MemoryStore>, worker: usize, succeed: bool) {
        let Some(admission) = self.holding[worker].clone() else {
            return;
        };
        self.commits += 1;
        let envelope = Envelope {
            fence: admission.fence.clone(),
            commit: format!("commit-{}", self.commits),
            status: if succeed {
                Status::Succeeded
            } else {
                Status::Failed {
                    class: "error".into(),
                    body_started: BodyStarted::Yes,
                    retry_after_ms: None,
                }
            },
            outputs: Vec::new(),
            report: Vec::new(),
            checks: Vec::new(),
            evaluation: None,
            empty: Vec::new(),
            paced: Vec::new(),
            capture: None,
            consumption: None,
            expanded: None,
        };
        let task = admission.invocation.id.task.clone();
        match engine.complete(&envelope) {
            Ok(receipt) => {
                // Only the newest fence of an invocation can be accepted.
                let newest = self.admitted[&task].last().unwrap();
                assert_eq!(
                    newest.fence, admission.fence,
                    "a superseded fence was accepted"
                );
                assert_eq!(receipt.completion, envelope.completion());
                self.accepted.push((envelope, receipt));
            }
            Err(Error::Rejected(Rejection::Stale)) => {}
            Err(other) => panic!("unexpected completion result: {other}"),
        }
    }

    fn step(&mut self, op: usize) {
        let mut engine = Engine::open(self.store.clone()).unwrap();
        let parent = self.id("parent");
        match op {
            0 | 1 => self.claim(&mut engine, op),
            2 | 3 => self.complete(&mut engine, op - 2, true),
            4 => self.complete(&mut engine, 0, false),
            5 => {
                if let Some(admission) = &self.holding[1] {
                    match engine.renew(&admission.fence, LEASE) {
                        Ok(_) | Err(Error::Rejected(Rejection::Stale)) => {}
                        Err(other) => panic!("unexpected renewal result: {other}"),
                    }
                }
            }
            6 => {
                engine.cancel(&parent).unwrap();
                self.cancelled_parent = true;
            }
            7 => {
                self.store.advance(i64::from(LEASE) + 1);
                for id in engine.expired(8).unwrap() {
                    engine.recover_expired(&id).unwrap();
                }
            }
            8 => {
                while engine.propagate(4).unwrap() {}
                let mut position = None;
                loop {
                    position = engine.reconcile(position.as_ref()).unwrap();
                    if position.is_none() {
                        break;
                    }
                }
            }
            _ => {
                // Every accepted envelope replays to its exact receipt.
                for (envelope, receipt) in &self.accepted {
                    assert_eq!(&engine.complete(envelope).unwrap(), receipt);
                }
            }
        }
        self.check(&mut engine);
    }

    fn check(&self, engine: &mut Engine<MemoryStore>) {
        // An accepted commit is never forgotten or changed.
        for (envelope, receipt) in &self.accepted {
            assert_eq!(
                engine.lookup(&envelope.commit).unwrap().as_ref(),
                Some(receipt)
            );
        }
        for (task, history) in &self.admitted {
            // Superseded fences are dead for good.
            for old in &history[..history.len() - 1] {
                assert!(matches!(
                    engine.renew(&old.fence, LEASE),
                    Err(Error::Rejected(Rejection::Stale))
                ));
            }
            // At most one success per invocation, and it is final.
            let successes: Vec<_> = self
                .accepted
                .iter()
                .filter(|(envelope, receipt)| {
                    &envelope.fence.invocation.task == task
                        && receipt.completion.status == OutcomeStatus::Succeeded
                })
                .collect();
            assert!(successes.len() <= 1, "{task} succeeded twice");
            if !successes.is_empty() {
                assert_eq!(self.state(engine, task), InvocationState::Succeeded);
            }
        }
        if self.cancelled_parent {
            let state = self.state(engine, "parent");
            assert!(
                !matches!(
                    state,
                    InvocationState::Ready | InvocationState::Running | InvocationState::RetryWait
                ),
                "cancelled parent is {state:?}"
            );
        }
    }
}

fn explore(world: &World, depth: u32, visited: &mut u64) {
    for op in 0..OPS {
        let mut next = world.fork();
        next.step(op);
        *visited += 1;
        if depth > 1 {
            explore(&next, depth - 1, visited);
        }
    }
}

#[test]
fn every_short_interleaving_keeps_the_protocol_invariants() {
    for loss_policy in [LossPolicy::Hold, LossPolicy::RetrySafe] {
        let mut visited = 0;
        explore(&World::new(loss_policy), 5, &mut visited);
        assert_eq!(visited, 111_110);
    }
}

/// Schedule evaluation and dispatch (AU-02): two evaluators, a dispatcher,
/// a dispatcher that dies after creating a run, lost commits and
/// acknowledgements of an evaluation, a finishing run and the clock moving
/// by a tick, in every order up to a fixed depth. After every step no tick
/// has two requests, no run lacks its request and no request names a run
/// that is missing; and from every state an undisturbed pass reaches one
/// dispatched run for every due tick.
mod schedules {
    use flow_engine::automation::request_run;
    use flow_engine::eligibility::PolicySpec;
    use flow_engine::project::{Desired, DesiredFlow, Value, canonical};
    use flow_engine::*;
    use flow_model::identity::blob_digest;
    use flow_model::native_task::LossPolicy;
    use flow_store_api::memory::MemoryStore;
    use flow_store_api::testkit::{CommitFault, Controlled, Controls};
    use flow_store_api::*;
    use serde_json::json;

    const HOUR: i64 = 3_600_000;
    const OPS: usize = 8;
    const FLOW: &str = "etl.orders";

    struct World {
        store: MemoryStore,
        clock_ms: i64,
        start_ms: i64,
    }

    fn spec() -> PlanSpec {
        PlanSpec::new(vec![TaskSpec {
            task: "a".into(),
            definition: blob_digest(b"a"),
            inputs: blob_digest(b"inputs"),
            outputs: Vec::new(),
            loss_policy: LossPolicy::Hold,
            queue: "default".into(),
            trigger_rule: TriggerRule::AllSuccess,
            retry: None,
            deadline_at_ms: None,
            attempt_timeout_ms: None,
            after: Vec::new(),
            writes: Vec::new(),
            once: false,
            checkpoint: None,
        }])
    }

    impl World {
        fn new() -> Self {
            let store = MemoryStore::initialize("deployment");
            let mut engine = Engine::open(store.clone()).unwrap();
            let desired = Desired {
                project: "sales".into(),
                target: "prod".into(),
                namespace: "deployment".into(),
                flows: vec![DesiredFlow {
                    name: FLOW.into(),
                    plan: spec(),
                    values: vec![Value {
                        path: "file".into(),
                        value: json!("flows/etl/orders.py"),
                        origin: "explicit".into(),
                        source: "rflow_project.yml:9".into(),
                    }],
                }],
                policy: PolicySpec::parse(b"{}").unwrap(),
                policy_values: Vec::new(),
                resources: Vec::new(),
                warnings: Vec::new(),
                on_missing: Default::default(),
                take_ownership: false,
                automations: Vec::new(),
                automation_on_missing: flow_engine::project::OnMissing::Warn,
                partitions: Default::default(),
            };
            let planned = engine.plan_project(&desired).unwrap();
            engine.apply_project(&planned.document, None, None).unwrap();
            let now = engine.now_ms().unwrap();
            let start_ms = (now / HOUR + 24) * HOUR;
            let value = |path: &str, value: serde_json::Value| json!({"path": path, "value": value, "origin": "explicit", "source": "x"});
            let document = canonical(&json!([
                value("catchup.mode", json!("all")),
                value("every", json!("1h")),
                value("flow", json!(FLOW)),
            ]));
            let mut handle = store.clone();
            let mut tx = handle.begin(Intent::Write).unwrap();
            tx.apply(vec![Mutation::InsertAutomation(AutomationRow {
                name: "hourly".into(),
                kind: AutomationKind::Schedule,
                flow: Some(FLOW.into()),
                state: AutomationState::Active,
                digest: blob_digest(document.as_bytes()),
                document,
                managed_by: "project:sales".into(),
                changed_generation: 1,
                pinned_revision: None,
                cursor: Some((start_ms - 1).to_string()),
                revision: 0,
                evaluation: 0,
                evaluation_run: None,
                due_at_ms: Some(start_ms - 1),
                paused_at_ms: None,
                last_evaluated_at_ms: None,
                last_result: None,
                changed_at_ms: start_ms - 1,
            })])
            .unwrap();
            tx.commit().unwrap();
            Self {
                store,
                clock_ms: start_ms + 1000,
                start_ms,
            }
        }

        fn fork(&self) -> Self {
            Self {
                store: self.store.fork(),
                ..*self
            }
        }

        fn engine(&self, fault: Option<CommitFault>) -> Engine<Controlled<MemoryStore>> {
            let controls = Controls::default();
            controls.freeze_clock(self.clock_ms);
            if let Some(fault) = fault {
                controls.fail_next_commit(fault);
            }
            Engine::open(Controlled {
                inner: self.store.clone(),
                controls,
            })
            .unwrap()
        }

        fn step(&mut self, op: usize) {
            match op {
                0 | 1 => {
                    self.engine(None).evaluate_automations(16).unwrap();
                }
                2 => {
                    self.engine(Some(CommitFault::CommitLost))
                        .evaluate_automations(16)
                        .unwrap();
                }
                3 => {
                    self.engine(Some(CommitFault::AcknowledgementLost))
                        .evaluate_automations(16)
                        .unwrap();
                }
                4 => {
                    self.engine(None).dispatch_requests(16).unwrap();
                }
                5 => {
                    // A dispatcher that dies after its run is sealed.
                    let mut engine = self.engine(None);
                    let pending = engine
                        .store_mut()
                        .begin(Intent::Read)
                        .unwrap()
                        .load_pending_requests(1)
                        .unwrap();
                    if let Some(request) = pending.first() {
                        engine.submit_flow(FLOW, &request_run(request)).unwrap();
                    }
                }
                6 => {
                    let mut engine = self.engine(None);
                    let worker = engine.register_worker("w", "host").unwrap();
                    if let Some(admission) =
                        engine.claim(&worker, &Selector::default(), 60_000).unwrap()
                    {
                        let envelope = Envelope {
                            fence: admission.fence.clone(),
                            commit: format!("{}-a", admission.invocation.id.run),
                            status: Status::Succeeded,
                            outputs: Vec::new(),
                            report: Vec::new(),
                            checks: Vec::new(),
                            evaluation: None,
                            empty: Vec::new(),
                            paced: Vec::new(),
                            capture: None,
                            consumption: None,
                            expanded: None,
                        };
                        engine.complete(&envelope).unwrap();
                    }
                }
                _ => self.clock_ms += HOUR,
            }
        }

        fn requests(&self) -> Vec<AutomationRequestRow> {
            let mut store = self.store.clone();
            store
                .begin(Intent::Read)
                .unwrap()
                .load_requests("hourly", None, 256)
                .unwrap()
        }

        fn runs(&self) -> Vec<RunRow> {
            let mut store = self.store.clone();
            store
                .begin(Intent::Read)
                .unwrap()
                .load_runs(None, 256)
                .unwrap()
        }

        fn due_ticks(&self) -> Vec<String> {
            (0..)
                .map(|n| self.start_ms + n * HOUR)
                .take_while(|at| *at <= self.clock_ms)
                .map(|at| flow_core::tick::key(at / 1000))
                .collect()
        }

        fn check(&self) {
            let requests = self.requests();
            let due = self.due_ticks();
            for request in &requests {
                assert!(due.contains(&request.key), "a request for a tick not due");
            }
            // Catch-up `all`: the requests are a prefix of the due ticks.
            let keys: Vec<&String> = requests.iter().map(|row| &row.key).collect();
            assert_eq!(keys, due.iter().take(keys.len()).collect::<Vec<_>>());
            let runs = self.runs();
            for run in &runs {
                let key = run
                    .run
                    .strip_prefix("hourly:")
                    .expect("only scheduled runs");
                assert!(
                    requests.iter().any(|row| row.key == key),
                    "a run without its request"
                );
            }
            for request in &requests {
                if let Some(run) = &request.run {
                    assert!(
                        runs.iter().any(|row| &row.run == run),
                        "a request names a missing run"
                    );
                }
            }
        }

        /// Undisturbed passes until nothing changes.
        fn settle(&self) {
            let settled = self.fork();
            let mut engine = settled.engine(None);
            for _ in 0..4 {
                engine.evaluate_automations(16).unwrap();
                engine.dispatch_requests(16).unwrap();
            }
            settled.check();
            let requests = settled.requests();
            assert_eq!(requests.len(), settled.due_ticks().len(), "a lost tick");
            assert!(
                requests
                    .iter()
                    .all(|row| row.state == RequestState::Dispatched)
            );
            assert_eq!(settled.runs().len(), requests.len(), "one run per tick");
        }
    }

    fn explore(world: &World, depth: u32, visited: &mut u64) {
        for op in 0..OPS {
            let mut next = world.fork();
            next.step(op);
            next.check();
            next.settle();
            *visited += 1;
            if depth > 1 {
                explore(&next, depth - 1, visited);
            }
        }
    }

    #[test]
    fn every_short_interleaving_of_evaluation_and_dispatch_makes_one_run_per_tick() {
        let mut visited = 0;
        explore(&World::new(), 4, &mut visited);
        assert_eq!(visited, 8 + 64 + 512 + 4096);
    }
}

/// Sensor evaluation (AU-05): two evaluators, a lost evaluation commit, a
/// dispatcher, a worker that completes the evaluator body (its commit kept
/// or its acknowledgement lost), an operator cursor reset, an operator's
/// manual evaluation (`rflow sensors evaluate`) and the clock
/// moving by the sensor's `every`, in every order up to a fixed depth. The
/// body requests `k<cursor>` and moves the cursor by one. After every step
/// at most one evaluation is outstanding, every evaluator request is
/// `eval-1..=N`, every run has its request and no request names a missing
/// run; from every state undisturbed passes leave nothing pending and the
/// sensor with no evaluation in flight.
mod sensors {
    use flow_engine::eligibility::PolicySpec;
    use flow_engine::project::{
        Desired, DesiredAutomation, DesiredFlow, OnMissing, Value, canonical,
    };
    use flow_engine::*;
    use flow_model::identity::blob_digest;
    use flow_model::native_task::LossPolicy;
    use flow_store_api::memory::MemoryStore;
    use flow_store_api::testkit::{CommitFault, Controlled, Controls};
    use flow_store_api::*;
    use serde_json::{Value as Json, json};

    const MINUTE: i64 = 60_000;
    const OPS: usize = 9;
    const FLOW: &str = "etl.orders";
    const SENSOR: &str = "files.watch";

    struct World {
        store: MemoryStore,
        clock_ms: i64,
    }

    fn spec(name: &str) -> PlanSpec {
        PlanSpec::new(vec![TaskSpec {
            task: name.into(),
            definition: blob_digest(name.as_bytes()),
            inputs: blob_digest(b"inputs"),
            outputs: Vec::new(),
            loss_policy: LossPolicy::RetrySafe,
            queue: "default".into(),
            trigger_rule: TriggerRule::AllSuccess,
            retry: None,
            deadline_at_ms: None,
            attempt_timeout_ms: None,
            after: Vec::new(),
            writes: Vec::new(),
            once: false,
            checkpoint: None,
        }])
    }

    fn value(path: &str, value: Json) -> Value {
        Value {
            path: path.into(),
            value,
            origin: "explicit".into(),
            source: "rflow_project.yml:9".into(),
        }
    }

    impl World {
        fn new() -> Self {
            let store = MemoryStore::initialize("deployment");
            let mut engine = Engine::open(store.clone()).unwrap();
            let mut evaluator = spec("watch");
            evaluator.evaluator = Some(Evaluator::Sensor);
            let flow = |name: &str, plan| DesiredFlow {
                name: name.into(),
                plan,
                values: vec![value("file", json!(format!("flows/{name}.py")))],
            };
            let desired = Desired {
                project: "sales".into(),
                target: "prod".into(),
                namespace: "deployment".into(),
                flows: vec![flow(FLOW, spec("a")), flow(SENSOR, evaluator)],
                policy: PolicySpec::parse(b"{}").unwrap(),
                policy_values: Vec::new(),
                resources: Vec::new(),
                warnings: Vec::new(),
                on_missing: Default::default(),
                take_ownership: false,
                automations: vec![DesiredAutomation {
                    kind: AutomationKind::Sensor,
                    name: SENSOR.into(),
                    flow: SENSOR.into(),
                    values: vec![
                        value("every", json!("1m")),
                        value("flow", json!(SENSOR)),
                        value("paused", Json::Null),
                    ],
                    calendar: flow_engine::project::CalendarSource {
                        zone: "UTC".into(),
                        tzif: None,
                        start_utc: 0,
                        end_utc: 1,
                    },
                }],
                automation_on_missing: OnMissing::Retire,
                partitions: Default::default(),
            };
            let planned = engine.plan_project(&desired).unwrap();
            engine.apply_project(&planned.document, None, None).unwrap();
            let clock_ms = engine.now_ms().unwrap() + MINUTE;
            Self { store, clock_ms }
        }

        fn fork(&self) -> Self {
            Self {
                store: self.store.fork(),
                ..*self
            }
        }

        fn engine(&self, fault: Option<CommitFault>) -> Engine<Controlled<MemoryStore>> {
            let controls = Controls::default();
            controls.freeze_clock(self.clock_ms);
            if let Some(fault) = fault {
                controls.fail_next_commit(fault);
            }
            Engine::open(Controlled {
                inner: self.store.clone(),
                controls,
            })
            .unwrap()
        }

        /// Claim one task and complete it: an evaluator body requests
        /// `k<cursor>` and moves the cursor by one.
        fn work(engine: &mut Engine<Controlled<MemoryStore>>, fault: Option<CommitFault>) {
            let worker = engine.register_worker("w", "host").unwrap();
            let Some(admission) = engine.claim(&worker, &Selector::default(), 60_000).unwrap()
            else {
                return;
            };
            let run = admission.invocation.id.run.clone();
            let context: Json = engine
                .run_summary(&run)
                .unwrap()
                .unwrap()
                .run
                .context
                .and_then(|text| serde_json::from_str(&text).ok())
                .unwrap_or(Json::Null);
            let evaluation = (context["key"]
                .as_str()
                .is_some_and(|key| key.starts_with("eval-")))
            .then(|| {
                let n = context["cursor"].as_i64().unwrap_or(0);
                Evaluation {
                    requests: vec![EvaluationRequest {
                        flow: FLOW.into(),
                        key: format!("k{n}"),
                        params: canonical(&json!({})),
                        partitions: None,
                    }],
                    cursor: Some(canonical(&json!(n + 1))),
                    more: false,
                    recovery: None,
                    discoveries: Default::default(),
                    retirements: Default::default(),
                }
            });
            let envelope = Envelope {
                fence: admission.fence.clone(),
                commit: format!("{run}-c"),
                status: Status::Succeeded,
                outputs: Vec::new(),
                report: Vec::new(),
                checks: Vec::new(),
                evaluation,
                empty: Vec::new(),
                paced: Vec::new(),
                capture: None,
                consumption: None,
                expanded: None,
            };
            if let Some(fault) = fault {
                engine.store_mut().controls.fail_next_commit(fault);
            }
            // A lost acknowledgement: the retry replays the stored receipt.
            if engine.complete(&envelope).is_err() {
                engine.complete(&envelope).unwrap();
            }
            while engine.propagate(16).unwrap() {}
        }

        fn step(&mut self, op: usize) {
            match op {
                0 | 1 => {
                    self.engine(None).evaluate_automations(16).unwrap();
                }
                2 => {
                    self.engine(Some(CommitFault::CommitLost))
                        .evaluate_automations(16)
                        .unwrap();
                }
                3 => {
                    self.engine(None).dispatch_requests(16).unwrap();
                }
                4 => Self::work(&mut self.engine(None), None),
                5 => Self::work(
                    &mut self.engine(None),
                    Some(CommitFault::AcknowledgementLost),
                ),
                6 => {
                    self.engine(None).reset_sensor_cursor(SENSOR, None).unwrap();
                }
                // A manual evaluation (`rflow sensors evaluate`): refused
                // while one is in flight.
                7 => match self.engine(None).evaluate_sensor(SENSOR, "ops") {
                    Ok(_) | Err(Error::Invalid(_)) => {}
                    Err(error) => panic!("manual evaluation: {error:?}"),
                },
                _ => self.clock_ms += MINUTE,
            }
        }

        fn row(&self) -> AutomationRow {
            let mut store = self.store.clone();
            let mut tx = store.begin(Intent::Read).unwrap();
            tx.load_automation(SENSOR).unwrap().unwrap()
        }

        fn requests(&self) -> Vec<AutomationRequestRow> {
            let mut store = self.store.clone();
            store
                .begin(Intent::Read)
                .unwrap()
                .load_requests(SENSOR, None, 256)
                .unwrap()
        }

        fn runs(&self) -> Vec<RunRow> {
            let mut store = self.store.clone();
            store
                .begin(Intent::Read)
                .unwrap()
                .load_runs(None, 256)
                .unwrap()
        }

        fn check(&self) {
            let row = self.row();
            let requests = self.requests();
            let evaluators: Vec<&AutomationRequestRow> = requests
                .iter()
                .filter(|request| request.key.starts_with("eval-"))
                .collect();
            for request in &evaluators {
                let n: i64 = request.key["eval-".len()..].parse().unwrap();
                assert!(
                    (1..=row.evaluation).contains(&n),
                    "an evaluator request beyond N"
                );
                assert_eq!(request.flow, SENSOR);
            }
            if let Some(run) = &row.evaluation_run {
                assert_eq!(*run, format!("{SENSOR}:eval-{}", row.evaluation));
            }
            for request in requests
                .iter()
                .filter(|request| !request.key.starts_with("eval-"))
            {
                assert_eq!(request.flow, FLOW);
            }
            let runs = self.runs();
            for run in &runs {
                let key = run
                    .run
                    .strip_prefix("files.watch:")
                    .expect("only sensor runs");
                assert!(
                    requests.iter().any(|row| row.key == key),
                    "a run without its request"
                );
            }
            for request in &requests {
                if let Some(run) = &request.run {
                    assert!(
                        runs.iter().any(|row| &row.run == run),
                        "a request names a missing run"
                    );
                }
            }
        }

        /// Undisturbed passes until nothing changes.
        fn settle(&self) {
            let settled = self.fork();
            let mut engine = settled.engine(None);
            for _ in 0..6 {
                engine.evaluate_automations(16).unwrap();
                engine.dispatch_requests(16).unwrap();
                for _ in 0..4 {
                    Self::work(&mut engine, None);
                }
            }
            settled.check();
            let requests = settled.requests();
            assert!(
                requests
                    .iter()
                    .all(|row| row.state == RequestState::Dispatched),
                "a request left pending"
            );
            let row = settled.row();
            if let Some(run) = &row.evaluation_run {
                let summary = engine.run_summary(run).unwrap().expect("its run");
                assert!(
                    summary
                        .states
                        .iter()
                        .all(|(state, _)| *state == InvocationState::Succeeded),
                    "an evaluation still in flight: {summary:?}"
                );
            }
            assert!(row.evaluation >= 1, "no evaluation started");
        }
    }

    fn explore(world: &World, depth: u32, visited: &mut u64) {
        for op in 0..OPS {
            let mut next = world.fork();
            next.step(op);
            next.check();
            next.settle();
            *visited += 1;
            if depth > 1 {
                explore(&next, depth - 1, visited);
            }
        }
    }

    #[test]
    fn every_short_interleaving_of_two_evaluators_applies_each_evaluation_once() {
        let mut visited = 0;
        explore(&World::new(), 4, &mut visited);
        assert_eq!(visited, 9 + 81 + 729 + 6561);
    }
}

/// Guard 9 in a run: `loads` after `poll` with the gate
/// `{task: poll, is: materialized, otherwise: skip}`. Two workers claim,
/// complete `poll` with rows, empty or failed, let leases expire, and the
/// controller propagates and moves the clock past the gate recheck, in
/// every order up to a fixed depth. After every step `loads` ran only
/// over an accepted success of `poll` that materialized, citing it in an
/// `admitted` decision of that epoch; it was skipped by its gate only
/// over an empty success, with a `skipped` decision and no dispatch; and
/// no decision names a commit that was not accepted.
mod gates {
    use flow_engine::*;
    use flow_model::identity::blob_digest;
    use flow_model::native_task::{InvocationId, LossPolicy, OutcomeStatus, Rejection};
    use flow_store_api::memory::MemoryStore;
    use flow_store_api::orders::OrderDecisionKind;
    use flow_store_api::*;
    use serde_json::{Value as Json, json};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// How many explored states had `loads` admitted, and skipped by its gate.
    static ADMITTED: AtomicU64 = AtomicU64::new(0);
    static SKIPPED: AtomicU64 = AtomicU64::new(0);

    const LEASE: u32 = 1_000;
    const RECHECK: u32 = 500;
    const OPS: usize = 8;

    #[derive(Clone)]
    struct World {
        store: MemoryStore,
        run: Submitted,
        workers: [String; 2],
        holding: [Option<Admission>; 2],
        /// Accepted successes of `poll`: commit and whether it had rows.
        polls: BTreeMap<String, bool>,
        commits: u32,
    }

    fn task(name: &str) -> TaskSpec {
        TaskSpec {
            task: name.into(),
            definition: blob_digest(name.as_bytes()),
            inputs: blob_digest(b"inputs"),
            outputs: Vec::new(),
            loss_policy: LossPolicy::RetrySafe,
            queue: "default".into(),
            trigger_rule: TriggerRule::AllSuccess,
            retry: Some(RetryPolicy::fixed(1, 10)),
            deadline_at_ms: None,
            attempt_timeout_ms: None,
            after: Vec::new(),
            writes: Vec::new(),
            once: false,
            checkpoint: None,
        }
    }

    fn limits() -> Limits {
        Limits {
            gate_recheck_ms: RECHECK,
            ..Limits::default()
        }
    }

    impl World {
        fn new() -> Self {
            let store = MemoryStore::initialize("deployment");
            let mut engine = Engine::open_with(store.clone(), limits()).unwrap();
            let mut poll = task("poll");
            poll.outputs = vec![SlotContract {
                slot: "asset.0".into(),
                codec_contract: blob_digest(b"codec"),
                required: false,
                keyed: false,
            }];
            let mut loads = task("loads");
            loads.after = vec![EdgeSpec::control("poll")];
            let mut plan = PlanSpec::new(vec![loads, poll]);
            plan.assets.insert(
                "poll".into(),
                TaskAssets {
                    outputs: BTreeMap::from([("sales:inbox".into(), "asset.0".into())]),
                    checks: BTreeMap::new(),
                    partitions: None,
                    expands: None,
                },
            );
            plan.requires.insert(
                "loads".into(),
                json!({"task": "poll", "is": "materialized", "otherwise": "skip"}),
            );
            let request = RunRequest {
                run: Some("run".into()),
                parameters: blob_digest(b"parameters"),
                deadline_at_ms: None,
                max_running: None,
                context: None,
            };
            let run = engine.submit(&plan, &request).unwrap();
            let workers = [
                engine.register_worker("a", "host").unwrap(),
                engine.register_worker("b", "host").unwrap(),
            ];
            Self {
                store,
                run,
                workers,
                holding: [None, None],
                polls: BTreeMap::new(),
                commits: 0,
            }
        }

        fn fork(&self) -> Self {
            Self {
                store: self.store.fork(),
                ..self.clone()
            }
        }

        fn id(&self, task: &str) -> InvocationId {
            InvocationId {
                run: self.run.run.clone(),
                revision: self.run.revision.clone(),
                task: task.into(),
            }
        }

        fn row(&self, engine: &mut Engine<MemoryStore>, task: &str) -> InvocationRow {
            engine
                .explain(&self.id(task), "observer")
                .unwrap()
                .unwrap()
                .invocation
        }

        fn decisions(&self) -> Vec<orders::OrderDecisionRow> {
            let mut store = self.store.clone();
            let mut tx = store.begin(Intent::Read).unwrap();
            tx.load_order_decisions(&self.run.run, Some("loads"))
                .unwrap()
        }

        fn claim(&mut self, engine: &mut Engine<MemoryStore>, worker: usize) {
            let Some(admission) = engine
                .claim(&self.workers[worker], &Selector::default(), LEASE)
                .unwrap()
            else {
                return;
            };
            if admission.invocation.id.task == "loads" {
                let parent = &admission.inputs[0];
                let commit = parent.evidence.as_ref().map(|e| e.commit.clone());
                assert!(
                    commit
                        .as_ref()
                        .is_some_and(|c| self.polls.get(c) == Some(&true)),
                    "loads ran without a materialized poll"
                );
                let admitted: Vec<Json> = self
                    .decisions()
                    .iter()
                    .filter(|row| {
                        row.kind == OrderDecisionKind::Admitted
                            && row.epoch == admission.fence.epoch
                    })
                    .map(|row| serde_json::from_str(&row.gates).unwrap())
                    .collect();
                assert_eq!(admitted.len(), 1, "an admission without its decision");
                assert_eq!(admitted[0]["commit"].as_str(), commit.as_deref());
            }
            self.holding[worker] = Some(admission);
        }

        fn complete(&mut self, engine: &mut Engine<MemoryStore>, worker: usize, outcome: u8) {
            let Some(admission) = self.holding[worker].clone() else {
                return;
            };
            self.commits += 1;
            let commit = format!("commit-{}", self.commits);
            let codec = blob_digest(b"codec");
            let envelope = Envelope {
                fence: admission.fence.clone(),
                commit: commit.clone(),
                status: if outcome == 2 {
                    Status::Failed {
                        class: "error".into(),
                        body_started: BodyStarted::Yes,
                        retry_after_ms: None,
                    }
                } else {
                    Status::Succeeded
                },
                outputs: if outcome == 0 && admission.invocation.id.task == "poll" {
                    vec![Output::inline("asset.0", &codec, *b"[1]")]
                } else {
                    Vec::new()
                },
                report: Vec::new(),
                checks: Vec::new(),
                evaluation: None,
                empty: Vec::new(),
                paced: Vec::new(),
                capture: None,
                consumption: None,
                expanded: None,
            };
            match engine.complete(&envelope) {
                Ok(receipt) => {
                    if admission.invocation.id.task == "poll"
                        && receipt.completion.status == OutcomeStatus::Succeeded
                    {
                        self.polls.insert(commit, outcome == 0);
                    }
                }
                Err(Error::Rejected(Rejection::Stale)) => {}
                Err(other) => panic!("unexpected completion result: {other}"),
            }
        }

        fn step(&mut self, op: usize) {
            let mut engine = Engine::open_with(self.store.clone(), limits()).unwrap();
            match op {
                0 | 1 => self.claim(&mut engine, op),
                2 => self.complete(&mut engine, 0, 0),
                3 => self.complete(&mut engine, 1, 1),
                4 => self.complete(&mut engine, 0, 2),
                5 => {
                    self.store.advance(i64::from(LEASE) + 1);
                    for id in engine.expired(8).unwrap() {
                        engine.recover_expired(&id).unwrap();
                    }
                }
                6 => while engine.propagate(4).unwrap() {},
                _ => self.store.advance(i64::from(RECHECK) + 1),
            }
            self.check(&mut engine);
        }

        fn check(&self, engine: &mut Engine<MemoryStore>) {
            let loads = self.row(engine, "loads");
            let decisions = self.decisions();
            for row in &decisions {
                let tree: Json = serde_json::from_str(&row.gates).unwrap();
                let commit = tree["commit"]
                    .as_str()
                    .expect("a decision cites its commit");
                let rows = self.polls.get(commit).copied();
                assert!(rows.is_some(), "a decision cites an unaccepted commit");
                match row.kind {
                    OrderDecisionKind::Admitted => assert_eq!(rows, Some(true)),
                    OrderDecisionKind::Skipped => assert_eq!(rows, Some(false)),
                    OrderDecisionKind::Failed => panic!("no gate of this world fails"),
                }
            }
            if loads.failure.as_deref() == Some(order::FAILURE_GATE_UNSATISFIED) {
                SKIPPED.fetch_add(1, Ordering::Relaxed);
                assert_eq!(loads.state, InvocationState::Skipped);
                assert_eq!(loads.epoch, 0, "a gate skip after a dispatch");
                assert!(
                    decisions
                        .iter()
                        .any(|row| row.kind == OrderDecisionKind::Skipped)
                );
            }
            if loads.epoch > 0 {
                ADMITTED.fetch_add(1, Ordering::Relaxed);
                assert!(
                    decisions
                        .iter()
                        .any(|row| row.kind == OrderDecisionKind::Admitted && row.epoch == 1)
                );
            }
        }
    }

    fn explore(world: &World, depth: u32, visited: &mut u64) {
        for op in 0..OPS {
            let mut next = world.fork();
            next.step(op);
            *visited += 1;
            if depth > 1 {
                explore(&next, depth - 1, visited);
            }
        }
    }

    #[test]
    fn every_short_interleaving_admits_or_settles_a_gated_task_only_on_its_evidence() {
        let mut visited = 0;
        explore(&World::new(), 5, &mut visited);
        assert_eq!(visited, 8 + 64 + 512 + 4096 + 32_768);
        // Both outcomes are reached, so the invariants are not vacuous.
        assert!(ADMITTED.load(Ordering::Relaxed) > 0);
        assert!(SKIPPED.load(Ordering::Relaxed) > 0);
    }
}

/// Guard 9 across runs: `load` of day 1 and day 2, each its own run, ordered
/// on one stream that starts at day 1, with `otherwise: skip`. Two workers
/// claim, complete with success or failure (without retry), let leases
/// expire, and the controller propagates and moves the clock past the park
/// recheck, in every order up to a fixed depth. After every step day 2 ran
/// only after an accepted success of day 1, citing it in an `admitted`
/// decision of that epoch; it was skipped only over a day 1 that failed for
/// good, with no dispatch; and day 1's unit is owned by an accepted success
/// exactly when one was accepted.
mod ordered {
    use flow_engine::*;
    use flow_model::identity::blob_digest;
    use flow_model::native_task::{InvocationId, LossPolicy, OutcomeStatus, Rejection};
    use flow_store_api::memory::MemoryStore;
    use flow_store_api::orders::{OrderDecisionKind, OrderFact};
    use flow_store_api::*;
    use serde_json::{Value as Json, json};
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicU64, Ordering};

    static ADMITTED: AtomicU64 = AtomicU64::new(0);
    static SKIPPED: AtomicU64 = AtomicU64::new(0);

    const LEASE: u32 = 1_000;
    const RECHECK: u32 = 500;
    const OPS: usize = 8;
    const DAY1: &str = "20260101T000000Z";

    #[derive(Clone)]
    struct World {
        store: MemoryStore,
        days: [Submitted; 2],
        workers: [String; 2],
        holding: [Option<Admission>; 2],
        /// Accepted successes of day 1.
        successes: BTreeSet<String>,
        commits: u32,
    }

    fn limits() -> Limits {
        Limits {
            gate_recheck_ms: RECHECK,
            ..Limits::default()
        }
    }

    fn day(run: &str, at: &str, start: &str) -> RunRequest {
        let context = json!({"kind": "schedule", "scheduled_at": at,
            "interval": {"start": start, "end": at}});
        RunRequest::with_context(Some(run.into()), context_document(&context).unwrap())
    }

    impl World {
        fn new() -> Self {
            let store = MemoryStore::initialize("deployment");
            let mut engine = Engine::open_with(store.clone(), limits()).unwrap();
            let load = TaskSpec {
                task: "load".into(),
                definition: blob_digest(b"load"),
                inputs: blob_digest(b"inputs"),
                outputs: Vec::new(),
                loss_policy: LossPolicy::RetrySafe,
                queue: "default".into(),
                trigger_rule: TriggerRule::AllSuccess,
                retry: None,
                deadline_at_ms: None,
                attempt_timeout_ms: None,
                after: Vec::new(),
                writes: Vec::new(),
                once: false,
                checkpoint: None,
            };
            let mut plan = PlanSpec::new(vec![load]);
            plan.order.insert(
                "load".into(),
                json!({"by": "interval", "after": "previous", "requires": "succeeded",
                    "otherwise": "skip", "unit": "strict", "stream": "daily", "start": DAY1}),
            );
            let days = [
                day("day1", "2026-01-01T00:00:00Z", "2025-12-31T00:00:00Z"),
                day("day2", "2026-01-02T00:00:00Z", "2026-01-01T00:00:00Z"),
            ]
            .map(|request| engine.submit(&plan, &request).unwrap());
            let workers = [
                engine.register_worker("a", "host").unwrap(),
                engine.register_worker("b", "host").unwrap(),
            ];
            Self {
                store,
                days,
                workers,
                holding: [None, None],
                successes: BTreeSet::new(),
                commits: 0,
            }
        }

        fn fork(&self) -> Self {
            Self {
                store: self.store.fork(),
                ..self.clone()
            }
        }

        fn id(&self, day: usize) -> InvocationId {
            InvocationId {
                run: self.days[day].run.clone(),
                revision: self.days[day].revision.clone(),
                task: "load".into(),
            }
        }

        fn row(&self, engine: &mut Engine<MemoryStore>, day: usize) -> InvocationRow {
            engine
                .explain(&self.id(day), "observer")
                .unwrap()
                .unwrap()
                .invocation
        }

        fn decisions(&self) -> Vec<orders::OrderDecisionRow> {
            let mut store = self.store.clone();
            let mut tx = store.begin(Intent::Read).unwrap();
            tx.load_order_decisions(&self.days[1].run, Some("load"))
                .unwrap()
        }

        fn unit(&self) -> orders::OrderUnitRow {
            let mut store = self.store.clone();
            let mut tx = store.begin(Intent::Read).unwrap();
            tx.load_order_units("daily", None, 4)
                .unwrap()
                .into_iter()
                .find(|unit| unit.position == DAY1)
                .expect("day 1's unit was written at submission")
        }

        fn claim(&mut self, engine: &mut Engine<MemoryStore>, worker: usize) {
            let Some(admission) = engine
                .claim(&self.workers[worker], &Selector::default(), LEASE)
                .unwrap()
            else {
                return;
            };
            if admission.invocation.id.run == self.days[1].run {
                let admitted: Vec<Json> = self
                    .decisions()
                    .iter()
                    .filter(|row| {
                        row.kind == OrderDecisionKind::Admitted
                            && row.epoch == admission.fence.epoch
                    })
                    .map(|row| serde_json::from_str(&row.gates).unwrap())
                    .collect();
                assert_eq!(admitted.len(), 1, "an admission without its decision");
                let commit = admitted[0]["commit"].as_str().unwrap_or_default();
                assert!(
                    self.successes.contains(commit),
                    "day 2 ran without an accepted success of day 1"
                );
            }
            self.holding[worker] = Some(admission);
        }

        fn complete(&mut self, engine: &mut Engine<MemoryStore>, worker: usize, ok: bool) {
            let Some(admission) = self.holding[worker].clone() else {
                return;
            };
            self.commits += 1;
            let commit = format!("commit-{}", self.commits);
            let envelope = Envelope {
                fence: admission.fence.clone(),
                commit: commit.clone(),
                status: if ok {
                    Status::Succeeded
                } else {
                    Status::Failed {
                        class: "error".into(),
                        body_started: BodyStarted::Yes,
                        retry_after_ms: None,
                    }
                },
                outputs: Vec::new(),
                report: Vec::new(),
                checks: Vec::new(),
                evaluation: None,
                empty: Vec::new(),
                paced: Vec::new(),
                capture: None,
                consumption: None,
                expanded: None,
            };
            match engine.complete(&envelope) {
                Ok(receipt) => {
                    if admission.invocation.id.run == self.days[0].run
                        && receipt.completion.status == OutcomeStatus::Succeeded
                    {
                        self.successes.insert(commit);
                    }
                }
                Err(Error::Rejected(Rejection::Stale)) => {}
                Err(other) => panic!("unexpected completion result: {other}"),
            }
        }

        fn step(&mut self, op: usize) {
            let mut engine = Engine::open_with(self.store.clone(), limits()).unwrap();
            match op {
                0 | 1 => self.claim(&mut engine, op),
                2 => self.complete(&mut engine, 0, true),
                3 => self.complete(&mut engine, 1, true),
                4 => self.complete(&mut engine, 0, false),
                5 => {
                    self.store.advance(i64::from(LEASE) + 1);
                    for id in engine.expired(8).unwrap() {
                        engine.recover_expired(&id).unwrap();
                    }
                }
                6 => while engine.propagate(4).unwrap() {},
                _ => self.store.advance(i64::from(RECHECK) + 1),
            }
            self.check(&mut engine);
        }

        fn check(&self, engine: &mut Engine<MemoryStore>) {
            let (first, second) = (self.row(engine, 0), self.row(engine, 1));
            let unit = self.unit();
            match unit.commit.as_deref() {
                Some(commit) => {
                    assert!(
                        self.successes.contains(commit),
                        "facts of an unaccepted commit"
                    );
                    assert_eq!(unit.facts, [OrderFact::Succeeded]);
                }
                None => assert!(
                    self.successes.is_empty(),
                    "an accepted success lost its facts"
                ),
            }
            let decisions = self.decisions();
            if decisions
                .iter()
                .any(|row| row.kind == OrderDecisionKind::Skipped)
            {
                SKIPPED.fetch_add(1, Ordering::Relaxed);
                assert_eq!(second.state, InvocationState::Skipped);
                assert_eq!(second.epoch, 0, "a gate skip after a dispatch");
                assert_eq!(first.state, InvocationState::Failed);
                assert!(self.successes.is_empty());
            }
            assert!(
                decisions
                    .iter()
                    .all(|row| row.kind != OrderDecisionKind::Failed),
                "no order of this world fails"
            );
            if second.epoch > 0 {
                ADMITTED.fetch_add(1, Ordering::Relaxed);
                assert!(!self.successes.is_empty());
            }
        }
    }

    fn explore(world: &World, depth: u32, visited: &mut u64) {
        for op in 0..OPS {
            let mut next = world.fork();
            next.step(op);
            *visited += 1;
            if depth > 1 {
                explore(&next, depth - 1, visited);
            }
        }
    }

    #[test]
    fn every_short_interleaving_admits_or_skips_a_later_day_only_on_the_earlier_days_outcome() {
        let mut visited = 0;
        explore(&World::new(), 5, &mut visited);
        assert_eq!(visited, 8 + 64 + 512 + 4096 + 32_768);
        assert!(ADMITTED.load(Ordering::Relaxed) > 0);
        assert!(SKIPPED.load(Ordering::Relaxed) > 0);
    }
}

/// Guard 9 over a grouped unit: `load` of one run occupying `b001` and
/// `b002` as a group, and two strict outside successors on the same sparse
/// stream, one at `b002` (inside the group's span) and one at `b003`, with
/// `otherwise: skip`. Two workers claim, complete with success or failure
/// (without retry), let leases expire, and the controller propagates and
/// moves the clock past the park recheck, in every order up to a fixed
/// depth. After every step: an outside successor ran only after an
/// accepted success its decision cites (the inside one: the group's), so
/// no unexecuted member was a successful predecessor; one was skipped only
/// over a group that failed for good, with no dispatch; and both members
/// are owned by the same accepted group success, marked grouped, exactly
/// when one was accepted (`b002` may be owned later by the inside
/// successor's own accepted success).
mod grouped {
    use flow_engine::*;
    use flow_model::identity::blob_digest;
    use flow_model::native_task::{InvocationId, LossPolicy, OutcomeStatus, Rejection};
    use flow_store_api::memory::MemoryStore;
    use flow_store_api::orders::{OrderDecisionKind, OrderFact};
    use flow_store_api::*;
    use serde_json::{Value as Json, json};
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicU64, Ordering};

    static ADMITTED: AtomicU64 = AtomicU64::new(0);
    static SKIPPED: AtomicU64 = AtomicU64::new(0);

    const LEASE: u32 = 1_000;
    const RECHECK: u32 = 500;
    const OPS: usize = 8;
    /// The group, the inside successor and the successor after it.
    const GROUP: usize = 0;
    const INSIDE: usize = 1;
    const AFTER: usize = 2;

    #[derive(Clone)]
    struct World {
        store: MemoryStore,
        runs: [Submitted; 3],
        workers: [String; 2],
        holding: [Option<Admission>; 2],
        /// Accepted successes of each run.
        successes: [BTreeSet<String>; 3],
        commits: u32,
    }

    fn limits() -> Limits {
        Limits {
            gate_recheck_ms: RECHECK,
            ..Limits::default()
        }
    }

    fn at(run: &str, keys: &[&str]) -> RunRequest {
        let context = json!({"kind": "manual", "keys": keys});
        RunRequest::with_context(Some(run.into()), context_document(&context).unwrap())
    }

    fn plan(unit: &str) -> PlanSpec {
        let load = TaskSpec {
            task: "load".into(),
            definition: blob_digest(b"load"),
            inputs: blob_digest(b"inputs"),
            outputs: Vec::new(),
            loss_policy: LossPolicy::RetrySafe,
            queue: "default".into(),
            trigger_rule: TriggerRule::AllSuccess,
            retry: None,
            deadline_at_ms: None,
            attempt_timeout_ms: None,
            after: Vec::new(),
            writes: Vec::new(),
            once: false,
            checkpoint: None,
        };
        let mut plan = PlanSpec::new(vec![load]);
        plan.order.insert(
            "load".into(),
            json!({"by": "explicit", "after": "recorded", "requires": "succeeded",
                "otherwise": "skip", "unit": unit, "stream": "batches", "start": "b001"}),
        );
        plan
    }

    impl World {
        fn new() -> Self {
            let store = MemoryStore::initialize("deployment");
            let mut engine = Engine::open_with(store.clone(), limits()).unwrap();
            let (group, strict) = (plan("group"), plan("strict"));
            let runs = [
                engine.submit(&group, &at("group", &["b001", "b002"])),
                engine.submit(&strict, &at("inside", &["b002"])),
                engine.submit(&strict, &at("after", &["b003"])),
            ]
            .map(Result::unwrap);
            let workers = [
                engine.register_worker("a", "host").unwrap(),
                engine.register_worker("b", "host").unwrap(),
            ];
            Self {
                store,
                runs,
                workers,
                holding: [None, None],
                successes: Default::default(),
                commits: 0,
            }
        }

        fn fork(&self) -> Self {
            Self {
                store: self.store.fork(),
                ..self.clone()
            }
        }

        fn id(&self, run: usize) -> InvocationId {
            InvocationId {
                run: self.runs[run].run.clone(),
                revision: self.runs[run].revision.clone(),
                task: "load".into(),
            }
        }

        fn which(&self, id: &InvocationId) -> usize {
            (0..3)
                .find(|run| self.runs[*run].run == id.run)
                .expect("one of the world's runs")
        }

        fn row(&self, engine: &mut Engine<MemoryStore>, run: usize) -> InvocationRow {
            engine
                .explain(&self.id(run), "observer")
                .unwrap()
                .unwrap()
                .invocation
        }

        fn decisions(&self, run: usize) -> Vec<orders::OrderDecisionRow> {
            let mut store = self.store.clone();
            let mut tx = store.begin(Intent::Read).unwrap();
            tx.load_order_decisions(&self.runs[run].run, Some("load"))
                .unwrap()
        }

        fn unit(&self, position: &str) -> orders::OrderUnitRow {
            let mut store = self.store.clone();
            let mut tx = store.begin(Intent::Read).unwrap();
            tx.load_order_units("batches", None, 4)
                .unwrap()
                .into_iter()
                .find(|unit| unit.position == position)
                .expect("an occupied position has its unit row")
        }

        fn claim(&mut self, engine: &mut Engine<MemoryStore>, worker: usize) {
            let Some(admission) = engine
                .claim(&self.workers[worker], &Selector::default(), LEASE)
                .unwrap()
            else {
                return;
            };
            let run = self.which(&admission.invocation.id);
            if run != GROUP {
                let admitted: Vec<Json> = self
                    .decisions(run)
                    .iter()
                    .filter(|row| {
                        row.kind == OrderDecisionKind::Admitted
                            && row.epoch == admission.fence.epoch
                    })
                    .map(|row| serde_json::from_str(&row.gates).unwrap())
                    .collect();
                assert_eq!(admitted.len(), 1, "an admission without its decision");
                let commit = admitted[0]["commit"].as_str().unwrap_or_default();
                // The inside successor's predecessor is the group's first
                // member; the later one's may be the inside one's success.
                let cited = if run == INSIDE {
                    self.successes[GROUP].contains(commit)
                } else {
                    self.successes[GROUP].contains(commit)
                        || self.successes[INSIDE].contains(commit)
                };
                assert!(cited, "a successor ran without an accepted predecessor");
            }
            self.holding[worker] = Some(admission);
        }

        fn complete(&mut self, engine: &mut Engine<MemoryStore>, worker: usize, ok: bool) {
            let Some(admission) = self.holding[worker].clone() else {
                return;
            };
            self.commits += 1;
            let commit = format!("commit-{}", self.commits);
            let envelope = Envelope {
                fence: admission.fence.clone(),
                commit: commit.clone(),
                status: if ok {
                    Status::Succeeded
                } else {
                    Status::Failed {
                        class: "error".into(),
                        body_started: BodyStarted::Yes,
                        retry_after_ms: None,
                    }
                },
                outputs: Vec::new(),
                report: Vec::new(),
                checks: Vec::new(),
                evaluation: None,
                empty: Vec::new(),
                paced: Vec::new(),
                capture: None,
                consumption: None,
                expanded: None,
            };
            match engine.complete(&envelope) {
                Ok(receipt) => {
                    if receipt.completion.status == OutcomeStatus::Succeeded {
                        let run = self.which(&admission.invocation.id);
                        self.successes[run].insert(commit);
                    }
                }
                Err(Error::Rejected(Rejection::Stale)) => {}
                Err(other) => panic!("unexpected completion result: {other}"),
            }
        }

        fn step(&mut self, op: usize) {
            let mut engine = Engine::open_with(self.store.clone(), limits()).unwrap();
            match op {
                0 | 1 => self.claim(&mut engine, op),
                2 => self.complete(&mut engine, 0, true),
                3 => self.complete(&mut engine, 1, true),
                4 => self.complete(&mut engine, 0, false),
                5 => {
                    self.store.advance(i64::from(LEASE) + 1);
                    for id in engine.expired(8).unwrap() {
                        engine.recover_expired(&id).unwrap();
                    }
                }
                6 => while engine.propagate(4).unwrap() {},
                _ => self.store.advance(i64::from(RECHECK) + 1),
            }
            self.check(&mut engine);
        }

        fn check(&self, engine: &mut Engine<MemoryStore>) {
            let group = &self.successes[GROUP];
            let (first, second) = (self.unit("b001"), self.unit("b002"));
            match first.commit.as_deref() {
                Some(commit) => {
                    assert!(group.contains(commit), "facts of an unaccepted commit");
                    assert_eq!(first.facts, [OrderFact::Succeeded]);
                    assert!(first.grouped, "a group's facts are marked grouped");
                    // The other member has the same success, unless the
                    // inside successor's own success replaced it.
                    let second_commit = second.commit.as_deref().unwrap_or_default();
                    assert!(
                        (second_commit == commit && second.grouped)
                            || (self.successes[INSIDE].contains(second_commit) && !second.grouped),
                        "the group's members disagree"
                    );
                }
                None => {
                    assert!(group.is_empty(), "an accepted success lost its facts");
                    assert!(
                        second.commit.is_none(),
                        "a member has facts before its group succeeded"
                    );
                }
            }
            let states = [0, 1, 2].map(|run| self.row(engine, run));
            for run in [INSIDE, AFTER] {
                let decisions = self.decisions(run);
                if decisions
                    .iter()
                    .any(|row| row.kind == OrderDecisionKind::Skipped)
                {
                    SKIPPED.fetch_add(1, Ordering::Relaxed);
                    assert_eq!(states[run].state, InvocationState::Skipped);
                    assert_eq!(states[run].epoch, 0, "a gate skip after a dispatch");
                    assert_eq!(states[GROUP].state, InvocationState::Failed);
                    assert!(group.is_empty());
                }
                assert!(
                    decisions
                        .iter()
                        .all(|row| row.kind != OrderDecisionKind::Failed),
                    "no order of this world fails"
                );
                if states[run].epoch > 0 {
                    ADMITTED.fetch_add(1, Ordering::Relaxed);
                    assert!(!group.is_empty(), "a member answered before its group");
                }
            }
        }
    }

    fn explore(world: &World, depth: u32, visited: &mut u64) {
        for op in 0..OPS {
            let mut next = world.fork();
            next.step(op);
            *visited += 1;
            if depth > 1 {
                explore(&next, depth - 1, visited);
            }
        }
    }

    #[test]
    fn every_short_interleaving_admits_or_skips_a_groups_successors_only_on_its_one_outcome() {
        let mut visited = 0;
        explore(&World::new(), 5, &mut visited);
        assert_eq!(visited, 8 + 64 + 512 + 4096 + 32_768);
        assert!(ADMITTED.load(Ordering::Relaxed) > 0);
        assert!(SKIPPED.load(Ordering::Relaxed) > 0);
    }
}

/// Guard 8's asset inputs (R32-M4-01, PT-04a): `report` reads slice `eu`
/// of `sales:orders` with `missing: wait`; no record exists at first. Two
/// workers claim, complete with success or a retryable failure, let leases
/// expire, a writer accepts a newer record of `eu`, and the controller
/// moves the clock past the park recheck, in every order up to a fixed
/// depth. After every step: the first admission pinned the record newest
/// when it committed, and no admission waited on a record that existed;
/// every later admission is given exactly those pins (S07: inputs never
/// move); the stored pins are those, at the first admission's epoch, and
/// nothing is pinned before an admission.
mod admissions {
    use flow_engine::partition::{
        AssetPartitionSpec, DomainSpec, ExtentSpec, InputPort, Missing, TaskPorts,
    };
    use flow_engine::*;
    use flow_model::identity::blob_digest;
    use flow_model::native_task::{InvocationId, LossPolicy, Rejection};
    use flow_store_api::memory::MemoryStore;
    use flow_store_api::partitions::{AssetInputState, Coverage};
    use flow_store_api::*;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// How many explored states admitted `report` with a record, and how
    /// many re-admitted it after a newer record.
    static ADMITTED: AtomicU64 = AtomicU64::new(0);
    static KEPT: AtomicU64 = AtomicU64::new(0);

    const LEASE: u32 = 1_000;
    const RECHECK: u32 = 500;
    const OPS: usize = 7;
    const ORDERS: &str = "sales:orders";

    #[derive(Clone)]
    struct World {
        store: MemoryStore,
        run: Submitted,
        workers: [String; 2],
        holding: [Option<Admission>; 2],
        /// The commits of the records of `eu`, oldest first.
        records: Vec<String>,
        /// The first admission's pins.
        pinned: Option<(i64, Vec<AssetInput>)>,
        commits: u32,
    }

    fn task(name: &str) -> TaskSpec {
        TaskSpec {
            task: name.into(),
            definition: blob_digest(name.as_bytes()),
            inputs: blob_digest(b"inputs"),
            outputs: Vec::new(),
            loss_policy: LossPolicy::RetrySafe,
            queue: "default".into(),
            trigger_rule: TriggerRule::AllSuccess,
            retry: Some(RetryPolicy::fixed(1, 10)),
            deadline_at_ms: None,
            attempt_timeout_ms: None,
            after: Vec::new(),
            writes: Vec::new(),
            once: false,
            checkpoint: None,
        }
    }

    fn limits() -> Limits {
        Limits {
            gate_recheck_ms: RECHECK,
            ..Limits::default()
        }
    }

    fn codec() -> String {
        blob_digest(b"codec")
    }

    impl World {
        fn new() -> Self {
            let store = MemoryStore::initialize("deployment");
            let mut engine = Engine::open_with(store.clone(), limits()).unwrap();
            let mut plan = PlanSpec::new(vec![task("report")]);
            plan.partitions.domains.insert(
                "regions".into(),
                DomainSpec::Static {
                    keys: vec!["eu".into()],
                },
            );
            plan.partitions.assets.insert(
                ORDERS.into(),
                AssetPartitionSpec {
                    domain: "regions".into(),
                    extent: ExtentSpec::default(),
                },
            );
            plan.partitions.ports.insert(
                "report".into(),
                TaskPorts {
                    inputs: vec![InputPort {
                        parameter: "orders".into(),
                        asset: ORDERS.into(),
                        mapping: None,
                        missing: Missing::Wait,
                        from: None,
                    }],
                    outputs: BTreeMap::new(),
                    consumes: Vec::new(),
                },
            );
            let context =
                plan::context_document(&json!({ "partitions": { "regions": { "keys": ["eu"] } } }))
                    .unwrap();
            let run = engine
                .submit(
                    &plan,
                    &RunRequest::with_context(Some("run".into()), context),
                )
                .unwrap();
            let workers = [
                engine.register_worker("a", "host").unwrap(),
                engine.register_worker("b", "host").unwrap(),
            ];
            Self {
                store,
                run,
                workers,
                holding: [None, None],
                records: Vec::new(),
                pinned: None,
                commits: 0,
            }
        }

        fn fork(&self) -> Self {
            Self {
                store: self.store.fork(),
                ..self.clone()
            }
        }

        fn id(&self) -> InvocationId {
            InvocationId {
                run: self.run.run.clone(),
                revision: self.run.revision.clone(),
                task: "report".into(),
            }
        }

        fn stored(&self) -> Vec<partitions::AssetInputRow> {
            let mut store = self.store.clone();
            let mut tx = store.begin(Intent::Read).unwrap();
            tx.load_asset_inputs(&self.run.run, Some("report")).unwrap()
        }

        /// A writer run accepts a value; a newer record of `eu` names it.
        fn write(&mut self, engine: &mut Engine<MemoryStore>) {
            let name = format!("writer-{}", self.records.len());
            let mut source = task("source");
            source.outputs = vec![SlotContract {
                slot: "return".into(),
                codec_contract: codec(),
                required: true,
                keyed: false,
            }];
            let request = RunRequest {
                run: Some(name.clone()),
                parameters: blob_digest(b"parameters"),
                deadline_at_ms: None,
                max_running: None,
                context: None,
            };
            let run = engine
                .submit(&PlanSpec::new(vec![source]), &request)
                .unwrap();
            let id = InvocationId {
                run: run.run.clone(),
                revision: run.revision.clone(),
                task: "source".into(),
            };
            let admission = engine
                .claim(&self.workers[0], &Selector::only(&id), LEASE)
                .unwrap()
                .expect("the writer is admitted");
            engine
                .complete(&Envelope {
                    fence: admission.fence.clone(),
                    commit: name.clone(),
                    status: Status::Succeeded,
                    outputs: vec![Output::inline("return", &codec(), *b"[1]")],
                    report: Vec::new(),
                    checks: Vec::new(),
                    empty: Vec::new(),
                    evaluation: None,
                    paced: Vec::new(),
                    capture: None,
                    consumption: None,
                    expanded: None,
                })
                .unwrap();
            let output = engine.outputs(&name).unwrap().remove(0);
            let mut store = self.store.clone();
            let mut tx = store.begin(Intent::Write).unwrap();
            tx.apply(vec![Mutation::InsertMaterialization(MaterializationRow {
                commit: name.clone(),
                asset: ORDERS.into(),
                partition: Some("eu".into()),
                run: name.clone(),
                task: "source".into(),
                epoch: 1,
                attempt: format!("{name}-attempt"),
                slot: "return".into(),
                size: output.size,
                digest: output.digest,
                accepted_at_ms: self.records.len() as i64 + 1,
                coverage: Coverage::Value,
                order_key: 0,
            })])
            .unwrap();
            assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
            self.records.push(name);
        }

        fn claim(&mut self, engine: &mut Engine<MemoryStore>, worker: usize) {
            let admission = engine
                .claim(&self.workers[worker], &Selector::only(&self.id()), LEASE)
                .unwrap();
            let Some(admission) = admission else {
                // Waiting on a missing slice only while no record exists.
                let row = engine.explain(&self.id(), "observer").unwrap().unwrap();
                let missing = row.guards.iter().any(|(_, verdict)| {
                    matches!(verdict, Verdict::Wait(Wait::InputMissing { .. }))
                });
                assert!(
                    !missing || self.records.is_empty(),
                    "a wait on a recorded slice"
                );
                return;
            };
            match &self.pinned {
                None => {
                    let newest = self.records.last().expect("admitted without a record");
                    assert_eq!(admission.asset_inputs.len(), 1);
                    let input = &admission.asset_inputs[0];
                    assert_eq!(input.state, AssetInputState::Bound);
                    assert_eq!(input.commit.as_ref(), Some(newest), "not the newest record");
                    ADMITTED.fetch_add(1, Ordering::Relaxed);
                    self.pinned = Some((admission.fence.epoch, admission.asset_inputs.clone()));
                }
                Some((_, pinned)) => {
                    assert_eq!(&admission.asset_inputs, pinned, "inputs moved");
                    if self.records.last() != pinned[0].commit.as_ref() {
                        KEPT.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            self.holding[worker] = Some(admission);
        }

        fn complete(&mut self, engine: &mut Engine<MemoryStore>, worker: usize, succeed: bool) {
            let Some(admission) = self.holding[worker].clone() else {
                return;
            };
            self.commits += 1;
            let envelope = Envelope {
                fence: admission.fence.clone(),
                commit: format!("commit-{}", self.commits),
                status: if succeed {
                    Status::Succeeded
                } else {
                    Status::Failed {
                        class: "error".into(),
                        body_started: BodyStarted::Yes,
                        retry_after_ms: None,
                    }
                },
                outputs: Vec::new(),
                report: Vec::new(),
                checks: Vec::new(),
                empty: Vec::new(),
                evaluation: None,
                paced: Vec::new(),
                capture: None,
                consumption: None,
                expanded: None,
            };
            match engine.complete(&envelope) {
                Ok(_) | Err(Error::Rejected(Rejection::Stale)) => {}
                Err(other) => panic!("unexpected completion result: {other}"),
            }
        }

        fn step(&mut self, op: usize) {
            let mut engine = Engine::open_with(self.store.clone(), limits()).unwrap();
            match op {
                0 | 1 => self.claim(&mut engine, op),
                2 => self.complete(&mut engine, 0, true),
                3 => self.complete(&mut engine, 1, false),
                4 => {
                    self.store.advance(i64::from(LEASE) + 1);
                    for id in engine.expired(8).unwrap() {
                        engine.recover_expired(&id).unwrap();
                    }
                }
                5 => self.write(&mut engine),
                _ => self.store.advance(i64::from(RECHECK) + 11),
            }
            self.check();
        }

        fn check(&self) {
            let stored = self.stored();
            match &self.pinned {
                None => assert!(stored.is_empty(), "pinned before an admission"),
                Some((epoch, pinned)) => {
                    assert_eq!(stored.len(), pinned.len());
                    for (row, input) in stored.iter().zip(pinned) {
                        assert_eq!(row.epoch, *epoch, "pins rewritten");
                        assert_eq!(
                            (&row.commit, row.state),
                            (&input.commit, input.state),
                            "stored pins moved"
                        );
                    }
                }
            }
        }
    }

    fn explore(world: &World, depth: u32, visited: &mut u64) {
        for op in 0..OPS {
            let mut next = world.fork();
            next.step(op);
            *visited += 1;
            if depth > 1 {
                explore(&next, depth - 1, visited);
            }
        }
    }

    #[test]
    fn every_short_interleaving_pins_the_newest_record_once_and_never_moves_it() {
        let mut visited = 0;
        explore(&World::new(), 6, &mut visited);
        assert_eq!(visited, 7 + 49 + 343 + 2_401 + 16_807 + 117_649);
        // Admissions and re-admissions over a newer record are reached, so
        // the invariants are not vacuous.
        assert!(ADMITTED.load(Ordering::Relaxed) > 0);
        assert!(KEPT.load(Ordering::Relaxed) > 0);
    }
}
