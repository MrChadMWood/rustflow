//! History run manifests over `history_run_batch` and `history_run`
//! (`history.export`), written once for both SQL backends like
//! [`crate::read`].
//!
//! History export writes a deployment's accepted outcomes as Parquet batches
//! ([`crate::read::reserve_history`]). A removed run must still answer
//! `inspect` from one place, so once a run is finished and every one of its
//! outcomes is in an acknowledged outcome batch, the export also writes the
//! run's manifest: its summary, every invocation's final state and every
//! accepted outcome with the outcome batch holding it. Manifests are
//! reserved, published and acknowledged in batches like outcomes and
//! lineage:
//!
//! ```text
//! reserve_runs ──► render + publish one file ──► acknowledge_runs
//!  resume the open batch,   (outside the store)    record the file's pin
//!  else reserve finished                           once
//!  runs
//! ```
//!
//! A reservation records each run's manifest digest ([`RunManifest::digest`]).
//! A finished run's rows no longer change, so the publisher renders the
//! same manifests, checked against those digests, to the same bytes after a
//! stop between publication and acknowledgement. Run retention keeps a run
//! while a history destination is declared and no acknowledged batch holds
//! its manifest (`unexported_history`), and the run's tombstone names that
//! batch ([`crate::RunTombstoneRow::archive_batch`]).
//!
//! Automations' evaluations are exported the same way, one automation's
//! range per batch, behind each automation's `exported_evaluation`
//! watermark ([`reserve_evaluations`]).

use crate::read::{Cells, Param, Session, Statement, deployment, render, select};
use crate::rows::*;
use crate::schema::Type;
use crate::{StoreError, StoreResult};
use flow_model::identity::blob_digest;
use flow_model::native_task::valid_digest;

mod evaluations;
pub use evaluations::*;

/// Lock key that serialises run-manifest reservations of one deployment.
const HISTORY_RUNS_LOCK: &str = "rustflow/history-runs";
/// Most runs one batch reserves.
pub const MAX_RUNS_BATCH: u32 = 256;
/// A batch stops taking runs once it holds this many invocations; it always
/// takes at least one run. Bounds the file one batch writes and one
/// `inspect` of a removed run reads.
pub const RUNS_BATCH_INVOCATIONS: i64 = 4096;

/// One invocation of a run manifest: its final state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunInvocation {
    pub task: String,
    pub state: InvocationState,
    pub epoch: i64,
    pub retries_used: i64,
}

/// One accepted outcome of a run manifest and the outcome batch holding it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOutcomeEvent {
    /// The outcome's commit id: its event id in the outcome batches.
    pub event: String,
    pub task: String,
    pub epoch: i64,
    pub succeeded: bool,
    pub outcome_digest: String,
    pub batch: String,
}

/// One unit an invocation of a run manifest occupied in its ordered
/// stream, with the unit's display label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOrderUnit {
    pub task: String,
    pub stream: String,
    pub position: String,
    pub label: String,
}

/// One retained guard 9 decision of a run manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunGateDecision {
    pub task: String,
    pub epoch: i64,
    pub kind: crate::orders::OrderDecisionKind,
    /// The gate tree with its evidence, canonical JSON as stored.
    pub gates: String,
    pub cut_ms: i64,
    pub decided_at_ms: i64,
}

/// What a history batch records of one finished run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunManifest {
    pub run: String,
    pub flow: Option<String>,
    pub revision: String,
    pub outcome: RunOutcome,
    pub created_at_ms: i64,
    pub finished_at_ms: i64,
    pub tasks: i64,
    /// By task.
    pub invocations: Vec<RunInvocation>,
    /// By commit id.
    pub outcomes: Vec<RunOutcomeEvent>,
    /// The run's stored context (`run.context`, canonical JSON): what
    /// started it, for a run an automation started.
    pub context: Option<String>,
    /// The units its ordered invocations occupied, by `(task, stream,
    /// position)`.
    pub order_units: Vec<RunOrderUnit>,
    /// Guard 9's retained decisions, by `(task, epoch, kind)`.
    pub gate_decisions: Vec<RunGateDecision>,
}

/// Length-prefixed fields: no value can be read as another field.
struct Digest(Vec<u8>);

impl Digest {
    fn new(domain: &str) -> Self {
        Self(domain.as_bytes().to_vec())
    }
    fn text(&mut self, value: &str) {
        self.0
            .extend_from_slice(&(value.len() as u64).to_be_bytes());
        self.0.extend_from_slice(value.as_bytes());
    }
    fn opt(&mut self, value: Option<&str>) {
        match value {
            None => self.0.push(0),
            Some(value) => {
                self.0.push(1);
                self.text(value);
            }
        }
    }
    fn int(&mut self, value: i64) {
        self.0.extend_from_slice(&value.to_be_bytes());
    }
    fn finish(self) -> String {
        blob_digest(&self.0)
    }
}

impl RunManifest {
    /// The SHA-256 of the manifest's fields: what a reservation records and
    /// a publication is checked against.
    pub fn digest(&self) -> String {
        let mut d = Digest::new("rustflow/history-run/v1\0");
        d.text(&self.run);
        d.opt(self.flow.as_deref());
        d.text(&self.revision);
        d.text(self.outcome.as_str());
        d.int(self.created_at_ms);
        d.int(self.finished_at_ms);
        d.int(self.tasks);
        d.int(self.invocations.len() as i64);
        for i in &self.invocations {
            d.text(&i.task);
            d.text(i.state.as_str());
            d.int(i.epoch);
            d.int(i.retries_used);
        }
        d.int(self.outcomes.len() as i64);
        for o in &self.outcomes {
            d.text(&o.event);
            d.text(&o.task);
            d.int(o.epoch);
            d.int(i64::from(o.succeeded));
            d.text(&o.outcome_digest);
            d.text(&o.batch);
        }
        // Appended only when present, so a run without a context keeps the
        // digest it had before contexts were recorded.
        if let Some(context) = &self.context {
            d.text("context");
            d.text(context);
        }
        // Likewise appended only for a run that occupied a unit or was
        // decided by a gate.
        if !self.order_units.is_empty() || !self.gate_decisions.is_empty() {
            d.text("order");
            d.int(self.order_units.len() as i64);
            for u in &self.order_units {
                d.text(&u.task);
                d.text(&u.stream);
                d.text(&u.position);
                d.text(&u.label);
            }
            d.int(self.gate_decisions.len() as i64);
            for g in &self.gate_decisions {
                d.text(&g.task);
                d.int(g.epoch);
                d.text(g.kind.as_str());
                d.text(&g.gates);
                d.int(g.cut_ms);
                d.int(g.decided_at_ms);
            }
        }
        d.finish()
    }
}

/// One run a batch holds, by its manifest digest.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RunsMember {
    pub run: String,
    pub digest: String,
}

/// The pin of a published run-manifest file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryRunsPin {
    pub sha256: String,
    pub size: u64,
}

/// One stored run-manifest reservation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunsBatch {
    /// `sha256:` over the incarnation and the members.
    pub batch_id: String,
    pub incarnation: String,
    pub reserved_at_ms: i64,
    /// In run order; never empty.
    pub members: Vec<RunsMember>,
    /// Recorded once, at acknowledgement.
    pub manifest: Option<HistoryRunsPin>,
}

impl RunsBatch {
    /// The identity of a batch of `members` reserved under `incarnation`.
    pub fn identity(incarnation: &str, members: &[RunsMember]) -> String {
        let mut sorted: Vec<&RunsMember> = members.iter().collect();
        sorted.sort_unstable();
        let mut d = Digest::new("rustflow/history-run-batch/v1\0");
        d.text(incarnation);
        for member in sorted {
            d.text(&member.run);
            d.text(&member.digest);
        }
        d.finish()
    }

    /// The file a batch is published as in a history archive.
    pub fn file_name(batch_id: &str) -> Option<String> {
        valid_digest(batch_id).then(|| format!("runs-{}.json", &batch_id[7..]))
    }
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("history runs {what}"))
}

fn statement(session: &dyn Session, sql: &str, columns: Vec<Type>) -> Statement {
    Statement {
        sql: render(&session.dialect(), sql),
        columns,
    }
}

fn terminal_states() -> String {
    InvocationState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(|state| format!("'{}'", state.as_str()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Up to `limit` runs, in key order, whose manifest a new batch may
/// reserve: retained, finished (sealed, every invocation terminal), without
/// a manifest yet, and with every accepted outcome in an acknowledged
/// outcome batch. With their declared task counts.
fn archivable(session: &mut dyn Session, limit: u32) -> StoreResult<Vec<(String, i64)>> {
    let sql = format!(
        "SELECT r.\"run\", r.\"tasks\" FROM @run r
         WHERE r.\"sealed\"
           AND NOT EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"run\" = r.\"run\")
           AND NOT EXISTS (SELECT 1 FROM @history_run h WHERE h.\"run\" = r.\"run\")
           AND NOT EXISTS (SELECT 1 FROM @invocation i
                           WHERE i.\"run\" = r.\"run\" AND i.\"state\" NOT IN ({}))
           AND NOT EXISTS (SELECT 1 FROM @event_outbox e
                           WHERE e.\"run\" = r.\"run\" AND e.\"kind\" IN ('succeeded', 'failed')
                             AND e.\"commit_id\" IS NOT NULL AND NOT e.\"exported\")
         ORDER BY r.\"run\" LIMIT ?1",
        terminal_states()
    );
    let query = statement(session, &sql, vec![Type::Text, Type::Int]);
    session
        .query(&query, &[Param::Int(i64::from(limit))])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok((c.text()?, c.int()?))
        })
        .collect()
}

/// The manifest of `run` from its current rows, or `None` when the run is
/// not retained or not finished.
pub fn run_manifest(session: &mut dyn Session, run: &str) -> StoreResult<Option<RunManifest>> {
    let query = select(&session.dialect(), "run", "WHERE \"run\" = ?1");
    let Some(row) = session.query(&query, &[Param::Text(run)])?.pop() else {
        return Ok(None);
    };
    let row = crate::read::run_row(row)?;
    let invocations = statement(
        session,
        "SELECT \"task\", \"state\", \"epoch\", \"retries_used\" FROM @invocation
         WHERE \"run\" = ?1 ORDER BY \"task\"",
        vec![Type::Text, Type::Text, Type::Int, Type::Int],
    );
    let invocations = session
        .query(&invocations, &[Param::Text(run)])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(RunInvocation {
                task: c.text()?,
                state: c.word(InvocationState::parse)?,
                epoch: c.int()?,
                retries_used: c.int()?,
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;
    let mut states: Vec<(InvocationState, i64)> = Vec::new();
    for invocation in &invocations {
        match states.iter_mut().find(|(s, _)| *s == invocation.state) {
            Some((_, n)) => *n += 1,
            None => states.push((invocation.state, 1)),
        }
    }
    let Some(outcome) = RunOutcome::of(row.sealed, row.cancel_requested_at_ms.is_some(), &states)
    else {
        return Ok(None);
    };
    let outcomes = statement(
        session,
        "SELECT a.\"commit_id\", a.\"task\", a.\"epoch\", a.\"status\", a.\"outcome\", e.\"batch\"
         FROM @event_outbox e JOIN @acceptance a ON a.\"commit_id\" = e.\"commit_id\"
         WHERE e.\"run\" = ?1 AND e.\"kind\" IN ('succeeded', 'failed')
         ORDER BY a.\"commit_id\"",
        vec![
            Type::Text,
            Type::Text,
            Type::Int,
            Type::Text,
            Type::Text,
            Type::Text,
        ],
    );
    let outcomes = session
        .query(&outcomes, &[Param::Text(run)])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(RunOutcomeEvent {
                event: c.text()?,
                task: c.text()?,
                epoch: c.int()?,
                succeeded: c.word(parse_outcome_status)?
                    == flow_model::native_task::OutcomeStatus::Succeeded,
                outcome_digest: c.text()?,
                batch: c
                    .opt_text()?
                    .ok_or_else(|| corrupt("outcome of a manifest is not exported"))?,
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;
    let finished = statement(
        session,
        "SELECT max(\"at_ms\") FROM @event_outbox WHERE \"run\" = ?1",
        vec![Type::Int],
    );
    let finished_at_ms = session
        .query(&finished, &[Param::Text(run)])?
        .pop()
        .map(|row| Cells::new(row).opt_int())
        .transpose()?
        .flatten()
        .unwrap_or(row.created_at_ms);
    // Members are immutable, and a unit's label never changes.
    let members = statement(
        session,
        "SELECT m.\"task\", m.\"stream\", m.\"position\", u.\"label\"
         FROM @order_member m LEFT JOIN @order_unit u
           ON u.\"stream\" = m.\"stream\" AND u.\"position\" = m.\"position\"
         WHERE m.\"run\" = ?1 ORDER BY m.\"task\", m.\"stream\", m.\"position\"",
        vec![Type::Text, Type::Text, Type::Text, Type::Text],
    );
    let order_units = session
        .query(&members, &[Param::Text(run)])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(RunOrderUnit {
                task: c.text()?,
                stream: c.text()?,
                position: c.text()?,
                label: c
                    .opt_text()?
                    .ok_or_else(|| corrupt("order member without its unit"))?,
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;
    let gate_decisions = crate::orders::decisions(session, run, None)?
        .into_iter()
        .map(|d| RunGateDecision {
            task: d.task,
            epoch: d.epoch,
            kind: d.kind,
            gates: d.gates,
            cut_ms: d.cut_ms,
            decided_at_ms: d.decided_at_ms,
        })
        .collect();
    Ok(Some(RunManifest {
        run: row.run,
        flow: row.flow,
        revision: row.revision,
        outcome,
        created_at_ms: row.created_at_ms,
        finished_at_ms,
        tasks: row.tasks,
        invocations,
        outcomes,
        context: row.context,
        order_units,
        gate_decisions,
    }))
}

fn open_batch(session: &mut dyn Session) -> StoreResult<Option<String>> {
    let open = select(
        &session.dialect(),
        "history_run_batch",
        "WHERE \"manifest_sha256\" IS NULL ORDER BY \"batch\" LIMIT 2",
    );
    let open = session.query(&open, &[])?;
    match open.len() {
        0 => Ok(None),
        1 => Ok(Some(
            Cells::new(open.into_iter().next().expect("one row")).text()?,
        )),
        _ => Err(corrupt("reservation: more than one open batch")),
    }
}

fn pin_of(c: &mut Cells) -> StoreResult<Option<HistoryRunsPin>> {
    match (c.opt_text()?, c.opt_int()?) {
        (Some(sha256), Some(size)) => Ok(Some(HistoryRunsPin {
            sha256,
            size: u64::try_from(size).map_err(|_| corrupt("manifest size"))?,
        })),
        (None, None) => Ok(None),
        _ => Err(corrupt("half-recorded manifest pin")),
    }
}

fn load_batch(session: &mut dyn Session, batch: &str) -> StoreResult<Option<RunsBatch>> {
    let query = select(
        &session.dialect(),
        "history_run_batch",
        "WHERE \"batch\" = ?1",
    );
    let Some(row) = session.query(&query, &[Param::Text(batch)])?.pop() else {
        return Ok(None);
    };
    let mut c = Cells::new(row);
    let batch_id = c.text()?;
    let incarnation = c.text()?;
    let reserved_at_ms = c.int()?;
    let manifest = pin_of(&mut c)?;
    let members = statement(
        session,
        "SELECT \"run\", \"digest\" FROM @history_run WHERE \"batch\" = ?1 ORDER BY \"run\"",
        vec![Type::Text, Type::Text],
    );
    let members = session
        .query(&members, &[Param::Text(batch)])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(RunsMember {
                run: c.text()?,
                digest: c.text()?,
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;
    let batch = RunsBatch {
        batch_id,
        incarnation,
        reserved_at_ms,
        members,
        manifest,
    };
    if batch.members.is_empty()
        || RunsBatch::identity(&batch.incarnation, &batch.members) != batch.batch_id
    {
        return Err(corrupt("stored batch does not match its members"));
    }
    Ok(Some(batch))
}

/// Whether a [`reserve_runs`] would return a batch: one is open, or a
/// finished run's manifest is not reserved yet. Reads only.
pub fn pending_runs(session: &mut dyn Session) -> StoreResult<bool> {
    deployment(session)?;
    Ok(open_batch(session)?.is_some() || !archivable(session, 1)?.is_empty())
}

/// In a write session: resume the one unacknowledged batch, or reserve the
/// manifests of at most `limit` archivable runs, in key order, under a new
/// batch (stopping once the batch holds [`RUNS_BATCH_INVOCATIONS`]
/// invocations). `Ok(None)` when there is nothing to reserve.
pub fn reserve_runs(session: &mut dyn Session, limit: u32) -> StoreResult<Option<RunsBatch>> {
    if !(1..=MAX_RUNS_BATCH).contains(&limit) {
        return Err(corrupt("batch limit out of range"));
    }
    let deployment = deployment(session)?;
    session.exclusive(HISTORY_RUNS_LOCK)?;
    if let Some(open) = open_batch(session)? {
        return load_batch(session, &open);
    }
    let mut members = Vec::new();
    let mut invocations = 0;
    for (run, tasks) in archivable(session, limit)? {
        if !members.is_empty() && invocations + tasks > RUNS_BATCH_INVOCATIONS {
            break;
        }
        let manifest =
            run_manifest(session, &run)?.ok_or_else(|| corrupt("archivable run vanished"))?;
        invocations += tasks;
        members.push(RunsMember {
            run,
            digest: manifest.digest(),
        });
    }
    if members.is_empty() {
        return Ok(None);
    }
    let incarnation = deployment.incarnation;
    let batch_id = RunsBatch::identity(&incarnation, &members);
    let now = session.now_ms()?;
    let dialect = session.dialect();
    session.execute(
        &render(
            &dialect,
            "INSERT INTO @history_run_batch (\"batch\", \"incarnation\", \"reserved_at_ms\")
             VALUES (?1, ?2, ?3)",
        ),
        &[
            Param::Text(&batch_id),
            Param::Text(&incarnation),
            Param::Int(now),
        ],
    )?;
    let insert = render(
        &dialect,
        "INSERT INTO @history_run (\"run\", \"batch\", \"digest\") VALUES (?1, ?2, ?3)",
    );
    for member in &members {
        session.execute(
            &insert,
            &[
                Param::Text(&member.run),
                Param::Text(&batch_id),
                Param::Text(&member.digest),
            ],
        )?;
    }
    Ok(Some(RunsBatch {
        batch_id,
        incarnation,
        reserved_at_ms: now,
        members,
        manifest: None,
    }))
}

/// The manifests of `batch`'s members from their current rows, in member
/// order, each checked against its reserved digest: what the publisher
/// renders. A member whose rows changed or went is refused as corrupt.
pub fn batch_manifests(
    session: &mut dyn Session,
    batch: &RunsBatch,
) -> StoreResult<Vec<RunManifest>> {
    deployment(session)?;
    batch
        .members
        .iter()
        .map(|member| match run_manifest(session, &member.run)? {
            Some(manifest) if manifest.digest() == member.digest => Ok(manifest),
            _ => Err(corrupt("member no longer matches its reserved manifest")),
        })
        .collect()
}

/// In a write session: record the pin of the published file of `batch`,
/// idempotently. A pin, once recorded, never changes.
pub fn acknowledge_runs(
    session: &mut dyn Session,
    batch: &str,
    pin: &HistoryRunsPin,
) -> StoreResult<()> {
    if !valid_digest(batch) || !valid_digest(&pin.sha256) {
        return Err(corrupt("acknowledgement is not a digest"));
    }
    deployment(session)?;
    session.exclusive(HISTORY_RUNS_LOCK)?;
    let stored = load_batch(session, batch)?
        .ok_or_else(|| corrupt("acknowledged batch was never reserved"))?;
    match &stored.manifest {
        Some(stored) if stored == pin => return Ok(()),
        Some(_) => {
            return Err(StoreError::Conflict(
                "history run batch was acknowledged with another manifest".into(),
            ));
        }
        None => {}
    }
    let size = i64::try_from(pin.size).map_err(|_| corrupt("manifest size"))?;
    let dialect = session.dialect();
    if session.execute(
        &render(
            &dialect,
            "UPDATE @history_run_batch SET \"manifest_sha256\" = ?2, \"manifest_size\" = ?3
             WHERE \"batch\" = ?1 AND \"manifest_sha256\" IS NULL",
        ),
        &[
            Param::Text(batch),
            Param::Text(&pin.sha256),
            Param::Int(size),
        ],
    )? != 1
    {
        return Err(StoreError::Conflict(
            "history run batch acknowledged concurrently".into(),
        ));
    }
    Ok(())
}

/// `Tx::load_history_runs_pin`: the pin of acknowledged batch `batch`, or
/// `None` while it is open or unknown. Reads only the batch row, which is
/// never deleted, so it answers after its members' runs are removed.
pub fn runs_pin(session: &mut dyn Session, batch: &str) -> StoreResult<Option<HistoryRunsPin>> {
    let query = select(
        &session.dialect(),
        "history_run_batch",
        "WHERE \"batch\" = ?1",
    );
    let Some(row) = session.query(&query, &[Param::Text(batch)])?.pop() else {
        return Ok(None);
    };
    let mut c = Cells::new(row);
    c.text()?;
    c.text()?;
    c.int()?;
    pin_of(&mut c)
}

/// Acknowledged batches and the runs they hold, and the open batch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunsCounts {
    pub acknowledged_batches: i64,
    pub archived_runs: i64,
    pub open_batch: Option<String>,
}

pub fn runs_counts(session: &mut dyn Session) -> StoreResult<RunsCounts> {
    deployment(session)?;
    let counts = statement(
        session,
        "SELECT (SELECT count(*) FROM @history_run_batch WHERE \"manifest_sha256\" IS NOT NULL),
            (SELECT count(*) FROM @history_run h JOIN @history_run_batch b
                ON b.\"batch\" = h.\"batch\" WHERE b.\"manifest_sha256\" IS NOT NULL)",
        vec![Type::Int, Type::Int],
    );
    let row = session
        .query(&counts, &[])?
        .pop()
        .ok_or_else(|| corrupt("count"))?;
    let mut c = Cells::new(row);
    Ok(RunsCounts {
        acknowledged_batches: c.int()?,
        archived_runs: c.int()?,
        open_batch: open_batch(session)?,
    })
}

/// Whether an outcome batch is reserved and not yet acknowledged, or an
/// outcome event is not yet reserved: the outcome half of
/// [`pending_runs`]. Reads only.
pub fn pending_outcomes(session: &mut dyn Session) -> StoreResult<bool> {
    deployment(session)?;
    let query = statement(
        session,
        "SELECT (SELECT count(*) FROM @history_batch WHERE \"manifest_sha256\" IS NULL)
            + (SELECT count(*) FROM @event_outbox
               WHERE \"kind\" IN ('succeeded', 'failed') AND \"commit_id\" IS NOT NULL
                 AND \"batch\" IS NULL)",
        vec![Type::Int],
    );
    let row = session
        .query(&query, &[])?
        .pop()
        .ok_or_else(|| corrupt("count"))?;
    Ok(Cells::new(row).int()? > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest() -> RunManifest {
        RunManifest {
            run: "r".into(),
            flow: Some("daily".into()),
            revision: format!("sha256:{}", "a".repeat(64)),
            outcome: RunOutcome::Succeeded,
            created_at_ms: 1,
            finished_at_ms: 2,
            tasks: 1,
            invocations: vec![RunInvocation {
                task: "t".into(),
                state: InvocationState::Succeeded,
                epoch: 1,
                retries_used: 0,
            }],
            outcomes: vec![RunOutcomeEvent {
                event: "c".into(),
                task: "t".into(),
                epoch: 1,
                succeeded: true,
                outcome_digest: format!("sha256:{}", "b".repeat(64)),
                batch: format!("sha256:{}", "c".repeat(64)),
            }],
            context: None,
            order_units: Vec::new(),
            gate_decisions: Vec::new(),
        }
    }

    #[test]
    fn a_manifest_digest_covers_every_field_and_a_batch_its_members_in_any_order() {
        let base = manifest();
        let mut changed = vec![base.clone(); 9];
        changed[0].flow = None;
        changed[1].outcome = RunOutcome::Failed;
        changed[2].finished_at_ms = 3;
        changed[3].invocations[0].retries_used = 1;
        changed[4].outcomes[0].succeeded = false;
        changed[5].outcomes[0].batch = format!("sha256:{}", "d".repeat(64));
        changed[6].context = Some(r#"{"automation":"nightly","key":"k"}"#.into());
        changed[7].order_units = vec![RunOrderUnit {
            task: "t".into(),
            stream: "asset:sales".into(),
            position: "20260101T000000Z".into(),
            label: "2026-01-01T00:00:00Z".into(),
        }];
        changed[8].gate_decisions = vec![RunGateDecision {
            task: "t".into(),
            epoch: 1,
            kind: crate::orders::OrderDecisionKind::Admitted,
            gates: r#"{"reason":"start_boundary"}"#.into(),
            cut_ms: 1,
            decided_at_ms: 1,
        }];
        let mut relabelled = changed[7].clone();
        relabelled.order_units[0].label = "day 1".into();
        changed.push(relabelled);
        for other in &changed {
            assert_ne!(other.digest(), base.digest());
        }
        assert_ne!(changed[9].digest(), changed[7].digest());
        assert_eq!(base.clone().digest(), base.digest());
        let a = RunsMember {
            run: "a".into(),
            digest: base.digest(),
        };
        let b = RunsMember {
            run: "b".into(),
            digest: changed[0].digest(),
        };
        let id = RunsBatch::identity("inc", &[a.clone(), b.clone()]);
        assert_eq!(id, RunsBatch::identity("inc", &[b.clone(), a.clone()]));
        assert_ne!(id, RunsBatch::identity("other", &[a.clone(), b]));
        assert_ne!(id, RunsBatch::identity("inc", &[a]));
        assert_eq!(
            RunsBatch::file_name(&id).unwrap(),
            format!("runs-{}.json", &id[7..])
        );
        assert_eq!(RunsBatch::file_name("runs"), None);
    }
}
