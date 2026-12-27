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
                }
            },
            outputs: Vec::new(),
            report: Vec::new(),
            checks: Vec::new(),
            evaluation: None,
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
/// or its acknowledgement lost), an operator cursor reset and the clock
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
    const OPS: usize = 8;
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
                    }],
                    cursor: Some(canonical(&json!(n + 1))),
                    more: false,
                    recovery: None,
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
        assert_eq!(visited, 8 + 64 + 512 + 4096);
    }
}
