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
