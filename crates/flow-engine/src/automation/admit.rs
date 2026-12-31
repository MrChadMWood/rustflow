//! Bounded admission, shared by every automation that pages through an
//! ordered membership: schedule ticks now, backfill members (AU-07) and
//! automatic backfill policies (AU-10) later.
//!
//! Members go in lazily, oldest first; bounded request rows come out. The
//! caller computes members (a schedule from its calendar, a backfill from
//! its range or member rows) and owns its cursor; this module decides how
//! many of them become requests now:
//!
//! - at most `batch` requests per step, and never more than leave
//!   `max_outstanding` requests of the automation outstanding (pending, or
//!   dispatched without an outcome);
//! - `order: sequential` admits one member at a time, only once every
//!   earlier request has an outcome; its predecessor's failure then
//!   `wait`s (admit nothing), `skip`s (go on) or `fail`s (record the
//!   member `skipped: predecessor_failed`);
//! - a member the caller already decided not to run (for example
//!   `missed_deadline`) is recorded `skipped` and uses no room.
//!
//! [`track`] is the other half: it records the outcome of an automation's
//! dispatched requests whose run finished, in the transaction that admits,
//! which is what frees room. [`coverage`] counts what an automation's
//! requests cover, by state and outcome (a backfill's coverage).

use crate::*;

/// The order in which members are admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    Any,
    Sequential,
}

impl Order {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "any" => Some(Self::Any),
            "sequential" => Some(Self::Sequential),
            _ => None,
        }
    }
}

/// What a failed predecessor does to the next member under
/// [`Order::Sequential`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnFailure {
    Wait,
    Skip,
    Fail,
}

impl OnFailure {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "wait" => Some(Self::Wait),
            "skip" => Some(Self::Skip),
            "fail" => Some(Self::Fail),
            _ => None,
        }
    }
}

/// The bounds of one admission step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    pub order: Order,
    pub on_failure: OnFailure,
    /// Most requests one step admits, at least 1.
    pub batch: u32,
    /// Most requests of the automation outstanding at once, at least 1.
    pub max_outstanding: u32,
}

/// One member offered for admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub key: String,
    pub flow: String,
    /// The run context document, canonical JSON (opaque here; its digest
    /// becomes the run's `parameters`).
    pub context: String,
    /// A backfill member's ordinal.
    pub ordinal: Option<i64>,
    /// Record it skipped with this reason instead of requesting a run.
    pub skip: Option<RequestReason>,
}

/// Where the automation stands before this step.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Standing {
    /// Requests outstanding after [`track`] recorded what finished.
    pub outstanding: u32,
    /// The outcome of the latest earlier member, when it has one (for
    /// [`Order::Sequential`]).
    pub previous: Option<RunOutcome>,
}

/// Why a step stopped before its members ran out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// `batch` requests were admitted: more may follow at once.
    Batch,
    /// `max_outstanding` (or, sequentially, one) request is outstanding.
    Backlog,
    /// Sequential `wait`: the predecessor failed.
    PredecessorFailed,
}

/// The result of one step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admitted {
    /// Rows to insert, in member order: `pending` and `skipped`.
    pub requests: Vec<AutomationRequestRow>,
    /// The last member consumed (admitted or recorded skipped), if any:
    /// the caller's cursor moves to it.
    pub last: Option<Member>,
    /// `None`: the members ran out.
    pub stopped: Option<Stop>,
}

impl Admitted {
    /// Requests that will run.
    pub fn pending(&self) -> usize {
        self.requests
            .iter()
            .filter(|row| row.state == RequestState::Pending)
            .count()
    }
}

/// The digest of a run context document: the run's `parameters` and the
/// request's `payload_digest`. It is AU-03's [`crate::context_digest`], so
/// a dispatched request's run replays under the same digest.
pub use crate::context_digest;

/// Admit from `members` for `automation`, evaluation `evaluation`, at
/// database time `now_ms`. Stops at the first member error.
pub fn admit<E>(
    automation: &str,
    evaluation: i64,
    now_ms: i64,
    policy: &Policy,
    standing: Standing,
    members: impl IntoIterator<Item = std::result::Result<Member, E>>,
) -> std::result::Result<Admitted, E> {
    let mut out = Admitted {
        requests: Vec::new(),
        last: None,
        stopped: None,
    };
    let mut outstanding = standing.outstanding;
    let mut previous = standing.previous;
    let mut admitted = 0u32;
    let row = |member: &Member, state: RequestState, reason: Option<RequestReason>| {
        AutomationRequestRow {
            automation: automation.to_owned(),
            key: member.key.clone(),
            flow: member.flow.clone(),
            payload_digest: context_digest(&member.context),
            context: member.context.clone(),
            evaluation,
            member: member.ordinal,
            created_at_ms: now_ms,
            state,
            reason,
            not_before_ms: now_ms,
            run: None,
            revision: None,
            dispatched_at_ms: None,
            outcome: None,
            finished_at_ms: None,
        }
    };
    let mut members = members.into_iter().peekable();
    loop {
        // Decide whether the next member may be taken before pulling it,
        // so a stop never consumes one.
        let room = outstanding < policy.max_outstanding.max(1);
        let sequential = policy.order == Order::Sequential;
        let stop = if admitted >= policy.batch.max(1) {
            Some(Stop::Batch)
        } else if !room || (sequential && outstanding > 0) {
            Some(Stop::Backlog)
        } else {
            None
        };
        let failed =
            sequential && matches!(previous, Some(RunOutcome::Failed | RunOutcome::Cancelled));
        let Some(next) = members.peek() else {
            return Ok(out);
        };
        let skipping = matches!(next, Ok(member) if member.skip.is_some());
        if let Some(stop) = stop
            && !skipping
        {
            out.stopped = Some(stop);
            return Ok(out);
        }
        if failed && !skipping && policy.on_failure == OnFailure::Wait {
            out.stopped = Some(Stop::PredecessorFailed);
            return Ok(out);
        }
        let member = members.next().expect("peeked")?;
        if let Some(reason) = member.skip {
            out.requests
                .push(row(&member, RequestState::Skipped, Some(reason)));
        } else if failed && policy.on_failure == OnFailure::Fail {
            out.requests.push(row(
                &member,
                RequestState::Skipped,
                Some(RequestReason::PredecessorFailed),
            ));
            admitted += 1;
        } else {
            out.requests.push(row(&member, RequestState::Pending, None));
            admitted += 1;
            outstanding += 1;
            // The predecessor of the next member has no outcome yet.
            previous = None;
        }
        out.last = Some(member);
    }
}

/// Record the outcome of up to `limit` outstanding requests of
/// `automation` whose run finished (or was removed by retention), and
/// return the mutations with the [`Standing`] they leave. The caller holds
/// the automation's row lock; the request rows are locked after it, in key
/// order. `previous` is the key of the latest earlier member, read for
/// [`Order::Sequential`].
pub fn track<T: Tx>(
    tx: &mut T,
    automation: &str,
    now_ms: i64,
    limit: u32,
    previous: Option<&str>,
) -> Result<(Vec<Mutation>, Standing)> {
    let mut mutations = Vec::new();
    let mut standing = Standing::default();
    let open = tx.load_open_requests(automation, limit.clamp(1, MAX_DISCOVERY_PAGE))?;
    for request in &open {
        let outcome = match (&request.state, &request.run) {
            (RequestState::Dispatched, Some(run)) => run_outcome(tx, run, now_ms)?,
            _ => None,
        };
        match outcome {
            Some((outcome, finished_at_ms)) => {
                let mut set = request.update();
                set.outcome = Some(outcome);
                set.finished_at_ms = Some(finished_at_ms.min(now_ms));
                mutations.push(Mutation::UpdateRequest {
                    automation: automation.to_owned(),
                    key: request.key.clone(),
                    expect_state: request.state,
                    set,
                });
                if previous == Some(request.key.as_str()) {
                    standing.previous = Some(outcome);
                }
            }
            None => standing.outstanding += 1,
        }
    }
    if standing.previous.is_none()
        && let Some(key) = previous
        && !open.iter().any(|request| request.key == key)
    {
        standing.previous = tx.load_request(automation, key)?.and_then(|request| {
            match (request.state, request.reason) {
                // A member recorded behind a failure (`on-failure:
                // fail`) passes that failure on; any other skip lets
                // the next member go.
                (RequestState::Skipped, Some(RequestReason::PredecessorFailed)) => {
                    Some(RunOutcome::Failed)
                }
                (RequestState::Skipped, _) => Some(RunOutcome::Succeeded),
                _ => request.outcome,
            }
        });
    }
    Ok((mutations, standing))
}

/// A run's outcome and the time it is recorded at, once it finished.
pub(crate) fn run_outcome<T: Tx>(
    tx: &mut T,
    run: &str,
    now_ms: i64,
) -> Result<Option<(RunOutcome, i64)>> {
    if let Some(summary) = tx.load_run_summary(run)? {
        return Ok(RunOutcome::of(
            summary.run.sealed,
            summary.run.cancel_requested_at_ms.is_some(),
            &summary.outcome_states(),
        )
        .map(|outcome| (outcome, now_ms)));
    }
    Ok(tx
        .load_tombstone(run)?
        .map(|tombstone| (tombstone.outcome, tombstone.finished_at_ms)))
}

/// What an automation's request rows cover (`rflow backfills show`):
/// counts by state and outcome, from one read. A dispatched request whose
/// run finished since its automation was last evaluated is counted by
/// that run's outcome.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Coverage {
    /// Request rows: members admitted or recorded skipped.
    pub requests: u64,
    /// Admitted and not yet submitted.
    pub pending: u64,
    /// Submitted, run not finished.
    pub running: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub cancelled: u64,
    /// Recorded skipped, by reason.
    pub skipped: BTreeMap<&'static str, u64>,
    /// Succeeded members whose run recorded a materialization, and a
    /// check result (when counted).
    pub materialized: u64,
    pub checked: u64,
}

impl Coverage {
    /// Members that run or ran: every request not skipped.
    pub fn admitted(&self) -> u64 {
        self.pending + self.running + self.succeeded + self.failed + self.cancelled
    }
}

/// The coverage of `automation`'s requests. With `assets`, the accepted
/// successes of each succeeded member's run are read for materializations
/// and check results. Locks nothing.
pub fn coverage<T: Tx>(
    tx: &mut T,
    automation: &str,
    now_ms: i64,
    assets: bool,
) -> Result<Coverage> {
    let mut out = Coverage::default();
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_requests(automation, after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        after = page.last().map(|request| request.key.clone());
        for request in page {
            out.requests += 1;
            let outcome = match (request.state, &request.run, request.outcome) {
                (RequestState::Skipped, ..) => {
                    let reason = request.reason.map_or("unknown", RequestReason::as_str);
                    *out.skipped.entry(reason).or_default() += 1;
                    continue;
                }
                (RequestState::Pending, ..) => {
                    out.pending += 1;
                    continue;
                }
                (_, _, Some(outcome)) => Some(outcome),
                (_, Some(run), None) => run_outcome(tx, run, now_ms)?.map(|(o, _)| o),
                (_, None, None) => None,
            };
            match outcome {
                None => out.running += 1,
                Some(RunOutcome::Failed) => out.failed += 1,
                Some(RunOutcome::Cancelled) => out.cancelled += 1,
                Some(RunOutcome::Succeeded) => {
                    out.succeeded += 1;
                    if let (true, Some(run)) = (assets, &request.run) {
                        let (materialized, checked) = recorded(tx, run)?;
                        out.materialized += u64::from(materialized);
                        out.checked += u64::from(checked);
                    }
                }
            }
        }
        if !full {
            return Ok(out);
        }
    }
}

/// Whether an acceptance's records materialized something: an accepted
/// empty slice satisfies the task's success but is no materialization
/// (decision 9.3).
fn holds_value(records: &[MaterializationRow]) -> bool {
    records
        .iter()
        .any(|record| record.coverage == flow_store_api::partitions::Coverage::Value)
}

/// Whether `run`'s accepted successes recorded a materialization (a value,
/// not an empty slice), and a check result.
fn recorded<T: Tx>(tx: &mut T, run: &str) -> Result<(bool, bool)> {
    let (mut materialized, mut checked) = (false, false);
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_run_page(run, after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.tasks.len() == MAX_DISCOVERY_PAGE as usize;
        after = page.tasks.last().map(|(row, _)| row.id.task.clone());
        for (row, attempt) in &page.tasks {
            let commit = attempt
                .as_ref()
                .and_then(|attempt| attempt.commit.as_deref());
            if let (InvocationState::Succeeded, Some(commit)) = (row.state, commit) {
                let (materializations, checks) = tx.load_asset_records(commit)?;
                materialized |= holds_value(&materializations);
                checked |= !checks.is_empty();
            }
        }
        if !full || (materialized && checked) {
            return Ok((materialized, checked));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_record_is_no_materialization() {
        let record = |coverage| MaterializationRow {
            commit: "c".into(),
            asset: "a".into(),
            partition: Some("k".into()),
            run: "r".into(),
            task: "t".into(),
            epoch: 0,
            attempt: "a".into(),
            slot: String::new(),
            size: 0,
            digest: String::new(),
            accepted_at_ms: 1,
            coverage,
            order_key: 0,
        };
        use flow_store_api::partitions::Coverage::{Empty, Value};
        assert!(!holds_value(&[]));
        assert!(!holds_value(&[record(Empty)]));
        assert!(holds_value(&[record(Empty), record(Value)]));
    }

    fn members(keys: &[&str]) -> Vec<std::result::Result<Member, ()>> {
        keys.iter()
            .map(|key| {
                Ok(Member {
                    key: (*key).to_owned(),
                    flow: "f".into(),
                    context: format!("{{\"key\":\"{key}\"}}"),
                    ordinal: None,
                    skip: (*key == "late").then_some(RequestReason::MissedDeadline),
                })
            })
            .collect()
    }

    fn policy(order: Order, on_failure: OnFailure, batch: u32, max: u32) -> Policy {
        Policy {
            order,
            on_failure,
            batch,
            max_outstanding: max,
        }
    }

    fn keys(admitted: &Admitted) -> Vec<(String, RequestState)> {
        admitted
            .requests
            .iter()
            .map(|row| (row.key.clone(), row.state))
            .collect()
    }

    #[test]
    fn batch_and_backlog_bound_a_step() {
        let p = policy(Order::Any, OnFailure::Wait, 2, 16);
        let a = admit(
            "s",
            1,
            5,
            &p,
            Standing::default(),
            members(&["a", "b", "c"]),
        )
        .unwrap();
        assert_eq!(a.pending(), 2);
        assert_eq!(a.stopped, Some(Stop::Batch));
        assert_eq!(a.last.unwrap().key, "b");
        let p = policy(Order::Any, OnFailure::Wait, 8, 3);
        let standing = Standing {
            outstanding: 2,
            previous: None,
        };
        let a = admit("s", 1, 5, &p, standing, members(&["a", "late", "b"])).unwrap();
        assert_eq!(
            keys(&a),
            vec![
                ("a".to_owned(), RequestState::Pending),
                ("late".to_owned(), RequestState::Skipped)
            ]
        );
        assert_eq!(a.stopped, Some(Stop::Backlog));
        let a = admit("s", 1, 5, &p, Standing::default(), members(&["a"])).unwrap();
        assert_eq!(a.stopped, None);
        assert_eq!(
            a.requests[0].payload_digest,
            context_digest("{\"key\":\"a\"}")
        );
    }

    #[test]
    fn sequential_admits_one_at_a_time_and_follows_on_failure() {
        let failed = Standing {
            outstanding: 0,
            previous: Some(RunOutcome::Failed),
        };
        let p = policy(Order::Sequential, OnFailure::Wait, 8, 16);
        let a = admit("s", 1, 5, &p, Standing::default(), members(&["a", "b"])).unwrap();
        assert_eq!(a.pending(), 1);
        assert_eq!(a.stopped, Some(Stop::Backlog));
        let a = admit("s", 1, 5, &p, failed, members(&["a"])).unwrap();
        assert!(a.requests.is_empty());
        assert_eq!(a.stopped, Some(Stop::PredecessorFailed));
        let p = policy(Order::Sequential, OnFailure::Skip, 8, 16);
        let a = admit("s", 1, 5, &p, failed, members(&["a", "b"])).unwrap();
        assert_eq!(keys(&a), vec![("a".to_owned(), RequestState::Pending)]);
        let p = policy(Order::Sequential, OnFailure::Fail, 2, 16);
        let a = admit("s", 1, 5, &p, failed, members(&["a", "b", "c"])).unwrap();
        assert!(
            a.requests
                .iter()
                .all(|row| row.reason == Some(RequestReason::PredecessorFailed))
        );
        assert_eq!(a.requests.len(), 2);
    }
}
