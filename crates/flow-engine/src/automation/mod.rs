//! Automation (R32-M4-05): evaluation and dispatch, done by any worker
//! holding the `automation` role as one bounded step of its loop.
//!
//! - [`Engine::evaluate_automations`] evaluates up to `limit` due
//!   automations, each in its own short transaction under its row lock: a
//!   second evaluator waits for the lock, finds the cursor advanced and
//!   writes nothing. One `match` on the kind is the only shared line;
//!   each kind has its module (`schedule`, `condition`, `backfill`,
//!   `sensor` and `recovery`; `fill` for the automatic backfill policies
//!   kept as conditions).
//! - [`Engine::dispatch_requests`] submits up to `limit` pending requests
//!   as runs `AUTOMATION:KEY` of their flow and marks them `dispatched`.
//!   The derived run id makes a repeated or concurrent dispatch a replay.
//! - [`Engine::automation_work`] is the read-first probe: with nothing due
//!   and nothing pending a pass writes nothing.
//!
//! See "Automation" in this crate's `ARCHITECTURE.md`.

pub mod admit;
pub mod backfill;
pub mod condition;
pub mod fill;
// AU-11 recovery evaluators: begin
pub mod recovery;
// AU-11 recovery evaluators: end
pub mod operator;
pub mod partitions;
pub mod retention;
pub mod schedule;
pub mod sensor;
pub mod slice_condition;
pub mod slices;
pub mod started;
pub mod stop;
pub mod wake;

use crate::*;

/// What one evaluation pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Evaluated {
    /// Each automation evaluated with the result recorded on its row; an
    /// automation that found nothing due is not listed.
    pub automations: Vec<(String, EvaluationResult)>,
    /// Requests created that will run.
    pub requested: u32,
}

/// What one dispatch pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Dispatched {
    /// Requests whose run this pass created.
    pub dispatched: u32,
    /// Requests whose run already existed (a lost acknowledgement, or
    /// another dispatcher), now marked.
    pub replayed: u32,
    /// Requests recorded `skipped` by a refusal.
    pub skipped: u32,
    /// Requests left `pending` for later (run limit under `catchup: all`,
    /// a refusal a later state can clear, an undecided commit).
    pub deferred: u32,
}

/// The probe of a pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AutomationWork {
    /// The database time read.
    pub now_ms: i64,
    /// The earliest time an automation is due or a request may be
    /// dispatched; `None`: nothing ever.
    pub next_ms: Option<i64>,
}

impl AutomationWork {
    pub fn due(&self) -> bool {
        self.next_ms.is_some_and(|next| next <= self.now_ms)
    }
}

/// Kinds the evaluator implements. The due query reads only these, so an
/// automation of another kind never takes the place of a due one.
const EVALUATED: &[AutomationKind] = &[
    AutomationKind::Schedule,
    AutomationKind::Condition,
    AutomationKind::Backfill,
    AutomationKind::Sensor,
    // AU-11 recovery evaluators: begin
    AutomationKind::Recovery,
    // AU-11 recovery evaluators: end
];

/// How long a request left `pending` by a refusal waits.
pub const DISPATCH_RETRY_MS: i64 = 10_000;

/// The run a request becomes: `AUTOMATION:KEY`, carrying the request's
/// context as `run.context`, whose digest (the request's `payload_digest`)
/// is the run's `parameters`. A run of that id with another context is a
/// `Conflict` (`run_conflict`).
pub fn request_run(request: &AutomationRequestRow) -> RunRequest {
    RunRequest::with_context(
        Some(format!("{}:{}", request.automation, request.key)),
        request.context.clone(),
    )
}

fn undecided(error: &Error) -> bool {
    matches!(
        error,
        Error::CommitUnknown | Error::Store(StoreError::Transient(_))
    )
}

impl<S: Store> Engine<S> {
    /// The read-first probe: when automation is next due or a request may
    /// next be dispatched. Writes nothing.
    pub fn automation_work(&mut self) -> Result<AutomationWork> {
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let due = tx
            .load_due_automations(EVALUATED, 1)?
            .into_iter()
            .find_map(|row| row.due_at_ms);
        let pending = tx
            .load_pending_requests(1)?
            .first()
            .map(|row| row.not_before_ms);
        let next_ms = match (due, pending) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        Ok(AutomationWork { now_ms, next_ms })
    }

    /// Evaluate up to `limit` due automations, each in one transaction.
    pub fn evaluate_automations(&mut self, limit: u32) -> Result<Evaluated> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let candidates = {
            let mut tx = self.store.begin(Intent::Read)?;
            let (_, now_ms) = tx.load_deployment()?;
            tx.load_due_automations(EVALUATED, limit)?
                .into_iter()
                .filter(|row| row.due_at_ms.is_some_and(|due| due <= now_ms))
                .map(|row| row.name)
                .collect::<Vec<_>>()
        };
        for name in &candidates {
            stop::at(stop::EVALUATION_READ, name);
        }
        let mut out = Evaluated::default();
        for name in candidates {
            match self.evaluate_one(&name, limit) {
                Ok(Some((result, requested))) => {
                    if let Some(result) = result {
                        out.automations.push((name, result));
                    }
                    out.requested += requested;
                }
                Ok(None) => {}
                // The next pass reads the row: its cursor says which.
                Err(error) if undecided(&error) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(out)
    }

    /// One automation's evaluation transaction; `None` when it is no
    /// longer due (another evaluator took it).
    fn evaluate_one(
        &mut self,
        name: &str,
        items: u32,
    ) -> Result<Option<(Option<EvaluationResult>, u32)>> {
        // A trigger over slices reads their statuses in a transaction of
        // its own first, so no automation transaction locks an invocation,
        // a run or a scope.
        let prefetch = {
            let mut tx = self.store.begin(Intent::Read)?;
            let (_, now_ms) = tx.load_deployment()?;
            match tx.load_automation(name)? {
                Some(row) if row.kind == AutomationKind::Condition && !fill::is_policy(&row) => {
                    let read =
                        slice_condition::read(&mut tx, &row, now_ms, self.limits.port_slices)?;
                    Some((row, read))
                }
                _ => None,
            }
        };
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let Some(row) = tx.load_automation(name)? else {
            return Ok(None);
        };
        if row.state != AutomationState::Active || row.due_at_ms.is_none_or(|due| due > now_ms) {
            return Ok(None);
        }
        let prefetch = match prefetch {
            // Another evaluator moved it since the read: the next pass
            // reads the new row.
            Some((read, _)) if read != row => return Ok(None),
            Some((_, prefetch)) => Some(prefetch),
            None => None,
        };
        let step = match row.kind {
            AutomationKind::Schedule => schedule::evaluate(&mut tx, &row, now_ms, items)?,
            // An automatic backfill policy is a project condition (AU-10).
            AutomationKind::Condition if fill::is_policy(&row) => {
                fill::evaluate(&mut tx, &row, now_ms, items)?
            }
            AutomationKind::Condition => {
                condition::evaluate(&mut tx, &row, now_ms, items, prefetch)?
            }
            AutomationKind::Backfill => backfill::evaluate(&mut tx, &row, now_ms, items)?,
            AutomationKind::Sensor => sensor::evaluate(&mut tx, &row, now_ms, items, None)?,
            // AU-11 recovery evaluators: begin
            // Its scan reads the holds in a transaction of its own first,
            // so no automation transaction locks an invocation.
            AutomationKind::Recovery => {
                drop(tx);
                return self.evaluate_recovery(name, items);
            } // AU-11 recovery evaluators: end
        };
        tx.apply(step.mutations)?;
        stop::at(stop::EVALUATION_COMMIT, name);
        committed(tx)?;
        stop::at(stop::EVALUATION_COMMITTED, name);
        Ok(Some((step.result, step.requested)))
    }

    /// Submit up to `limit` pending requests whose time has come, in
    /// `(not_before_ms, created_at_ms, automation, key)` order. A request a
    /// refusal leaves pending is passed over, not waited on.
    pub fn dispatch_requests(&mut self, limit: u32) -> Result<Dispatched> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let (now_ms, pending) = {
            let mut tx = self.store.begin(Intent::Read)?;
            let (_, now_ms) = tx.load_deployment()?;
            (now_ms, tx.load_pending_requests(limit)?)
        };
        for request in &pending {
            stop::at(stop::DISPATCH_READ, &request.automation);
        }
        let mut out = Dispatched::default();
        let mut keeps: BTreeMap<String, bool> = BTreeMap::new();
        let mut pins: BTreeMap<String, Option<String>> = BTreeMap::new();
        for request in pending {
            if request.not_before_ms > now_ms {
                // Ordered by `not_before_ms`: none after it is due either.
                break;
            }
            // A backfill's member runs the revision it pinned.
            stop::at(stop::DISPATCH_RUN, &request.automation);
            let submitted = self.submit_request(&request, &mut pins);
            if submitted.is_ok() {
                stop::at(stop::DISPATCH_SUBMITTED, &request.automation);
            }
            let mark = match submitted {
                Ok(submitted) => Mark::Dispatched(submitted),
                Err(error) if undecided(&error) => {
                    out.deferred += 1;
                    continue;
                }
                Err(Error::Rejected(Rejection::Conflict)) => Mark::Skip(RequestReason::RunConflict),
                Err(Error::Invalid(found)) => match found.first().map(|d| d.code) {
                    Some(RUN_LIMIT_REACHED) => {
                        let keep = match keeps.get(&request.automation) {
                            Some(keep) => *keep,
                            None => {
                                let keep = self.keeps_pending(&request.automation)?;
                                keeps.insert(request.automation.clone(), keep);
                                keep
                            }
                        };
                        if keep {
                            Mark::Later
                        } else {
                            Mark::Skip(RequestReason::RunLimit)
                        }
                    }
                    // A flow that admits no run of this automation: retired,
                    // never registered, or another automation's evaluator.
                    Some(
                        project::FLOW_RETIRED | "FLOW_NOT_REGISTERED" | sensor::FLOW_IS_EVALUATOR,
                    ) => Mark::Skip(RequestReason::FlowRetired),
                    Some("RUN_EXPIRED") => Mark::Skip(RequestReason::RunExpired),
                    // AU-11 recovery evaluators: begin
                    Some(recovery::HOLD_CLOSED) => Mark::Skip(RequestReason::HoldClosed),
                    // AU-11 recovery evaluators: end
                    // A refusal of the selection itself is final (PT-08):
                    // no later state admits it. Any other may clear, and
                    // is tried again later.
                    code => code
                        .and_then(RequestReason::of_refusal)
                        .map_or(Mark::Later, Mark::Skip),
                },
                Err(error) => return Err(error),
            };
            match self.mark(&request, mark) {
                Ok(Marked::Dispatched { replayed: false }) => out.dispatched += 1,
                Ok(Marked::Dispatched { replayed: true }) => out.replayed += 1,
                Ok(Marked::Skipped) => out.skipped += 1,
                Ok(Marked::Later) => out.deferred += 1,
                Ok(Marked::Gone) => {}
                Err(error) if undecided(&error) => out.deferred += 1,
                Err(error) => return Err(error),
            }
        }
        Ok(out)
    }

    /// Whether a request of `automation` stays pending at its flow's run
    /// limit. Only a schedule with `catchup: latest` or `none` skips it;
    /// every other kind keeps it.
    fn keeps_pending(&mut self, automation: &str) -> Result<bool> {
        let row = self
            .store
            .begin(Intent::Read)?
            .load_automation(automation)?;
        Ok(match row {
            Some(row) if row.kind == AutomationKind::Schedule => {
                schedule::keeps_pending_at_limit(&row)
            }
            _ => true,
        })
    }

    /// Record what dispatch decided, if the request is still `pending`.
    fn mark(&mut self, request: &AutomationRequestRow, mark: Mark) -> Result<Marked> {
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        // Lock order: the automation row, then its request.
        let row = tx.load_automation(&request.automation)?;
        let Some(stored) = tx.load_request(&request.automation, &request.key)? else {
            return Ok(Marked::Gone);
        };
        if stored.state != RequestState::Pending {
            return Ok(Marked::Gone);
        }
        let mut set = stored.update();
        let mut mutations = Vec::new();
        let marked = match mark {
            Mark::Dispatched(submitted) => {
                // A member run that already ended (another worker ran it
                // between the submission and this mark) wakes its backfill
                // here: its own end found the request still pending.
                if let Some(wake) = wake::dispatched(&mut tx, row, &submitted.run, now_ms)? {
                    mutations.push(wake);
                    self.woken = true;
                }
                set.state = RequestState::Dispatched;
                set.run = Some(submitted.run);
                set.revision = Some(submitted.revision);
                set.dispatched_at_ms = Some(now_ms);
                Marked::Dispatched {
                    replayed: submitted.replayed,
                }
            }
            Mark::Skip(reason) => {
                set.state = RequestState::Skipped;
                set.reason = Some(reason);
                Marked::Skipped
            }
            Mark::Later => {
                set.not_before_ms = now_ms + DISPATCH_RETRY_MS;
                Marked::Later
            }
        };
        // The automation row before its request (the wake's lock is held).
        mutations.push(Mutation::UpdateRequest {
            automation: request.automation.clone(),
            key: request.key.clone(),
            expect_state: RequestState::Pending,
            set,
        });
        tx.apply(mutations)?;
        stop::at(stop::DISPATCH_MARK, &request.automation);
        committed(tx)?;
        Ok(marked)
    }

    /// One automation pass: the probe, then, when something is due,
    /// evaluation and dispatch of up to `limit` each, then the probe again
    /// for the next wake. With nothing due it writes nothing.
    pub fn automation_pass(&mut self, limit: u32) -> Result<AutomationPass> {
        let work = self.automation_work()?;
        if !work.due() {
            return Ok(AutomationPass {
                next_ms: work.next_ms,
                now_ms: work.now_ms,
                ..AutomationPass::default()
            });
        }
        let evaluated = self.evaluate_automations(limit)?;
        let dispatched = self.dispatch_requests(limit)?;
        let after = self.automation_work()?;
        Ok(AutomationPass {
            ran: true,
            evaluated,
            dispatched,
            next_ms: after.next_ms,
            now_ms: after.now_ms,
        })
    }
}

/// What a pass did and when the next is due.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AutomationPass {
    /// Something was due: the pass evaluated and dispatched.
    pub ran: bool,
    pub evaluated: Evaluated,
    pub dispatched: Dispatched,
    /// The database time of the last probe.
    pub now_ms: i64,
    /// When automation is next due or a request next dispatchable.
    pub next_ms: Option<i64>,
}

enum Mark {
    Dispatched(Submitted),
    Skip(RequestReason),
    Later,
}

enum Marked {
    Dispatched {
        replayed: bool,
    },
    Skipped,
    Later,
    /// Already marked by another dispatcher.
    Gone,
}
