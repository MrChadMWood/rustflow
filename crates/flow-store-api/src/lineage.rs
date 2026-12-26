//! Lineage emission over `lineage_batch` and `lineage_event`, written once
//! for both SQL backends like [`crate::read`].
//!
//! The emitter (`lineage.emit`, `rflow lineage emit`) derives OpenLineage
//! events from a reader snapshot; the store cannot. So the emitter offers
//! its events as [`LineageMember`]s (an identity, the native run of a run
//! event and whether it is the run's terminal event), and this module
//! records which of them a batch reserves:
//!
//! ```text
//! reserve_lineage ──► write segment + manifest ──► acknowledge_lineage
//!  resume the open batch,    (outside the store)      record the manifest pin
//!  else reserve new members                           once
//! ```
//!
//! As for history export there is at most one open (unacknowledged)
//! batch, and a reservation resumes it before it reserves anything new, so
//! a stop between the write and the acknowledgement replays the same
//! members, which the emitter renders to the same bytes. An event is
//! reserved at most once: delivery is at least once, and a consumer
//! deduplicates a replayed segment by the events' own identity.
//!
//! A run whose terminal event (`last`) is reserved offers nothing more:
//! its events are skipped without being compared one by one. The run
//! retention guard `unemitted_lineage` keeps a run until its terminal
//! event is in an acknowledged batch ([`crate::retention`]).

use crate::read::{Cells, Param, Session, Statement, deployment, render, select};
use crate::schema::Type;
use crate::{StoreError, StoreResult};
use flow_model::identity::blob_digest;
use flow_model::native_task::{valid_digest, valid_key};
use std::collections::BTreeSet;

/// Lock key that serialises lineage emitters of one deployment.
const LINEAGE_LOCK: &str = "rustflow/lineage-emit";
/// Most events one batch reserves.
pub const MAX_LINEAGE_BATCH: u32 = 1024;

/// One event an emitter offers or a batch holds.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LineageMember {
    /// The event's identity: `sha256:` and 64 hexadecimal digits.
    pub event: String,
    /// The native run of a run event; `None` for a static job or dataset
    /// event.
    pub run: Option<String>,
    /// The run's terminal event: the emitter derives nothing more of it.
    pub last: bool,
}

/// The pin of a published batch manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineagePin {
    pub sha256: String,
    pub size: u64,
}

/// One stored reservation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LineageBatch {
    /// `sha256:` over the incarnation and the member identities.
    pub batch_id: String,
    pub incarnation: String,
    pub reserved_at_ms: i64,
    /// In identity order; never empty.
    pub members: Vec<LineageMember>,
    /// Recorded once, at acknowledgement.
    pub manifest: Option<LineagePin>,
}

impl LineageBatch {
    /// The identity of a batch of `members` reserved under `incarnation`.
    pub fn identity(incarnation: &str, members: &[LineageMember]) -> String {
        let mut events: Vec<&str> = members.iter().map(|m| m.event.as_str()).collect();
        events.sort_unstable();
        let mut text = format!("rustflow/lineage-batch/v1\0{incarnation}");
        for event in events {
            text.push('\0');
            text.push_str(event);
        }
        blob_digest(text.as_bytes())
    }

    /// Whether `event` is a member.
    pub fn holds(&self, event: &str) -> bool {
        self.members
            .binary_search_by(|m| m.event.as_str().cmp(event))
            .is_ok()
    }
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("lineage {what}"))
}

fn statement(session: &dyn Session, sql: &str, columns: Vec<Type>) -> Statement {
    Statement {
        sql: render(&session.dialect(), sql),
        columns,
    }
}

fn valid_member(member: &LineageMember) -> bool {
    valid_digest(&member.event)
        && member.run.as_deref().is_none_or(valid_key)
        && (!member.last || member.run.is_some())
}

/// What is already reserved: the runs whose terminal event is reserved, and
/// the other events of every other run and the static events.
struct Reserved {
    finished: BTreeSet<String>,
    events: BTreeSet<String>,
}

impl Reserved {
    fn load(session: &mut dyn Session) -> StoreResult<Self> {
        let finished = statement(
            session,
            "SELECT DISTINCT \"run\" FROM @lineage_event WHERE \"last\" AND \"run\" IS NOT NULL",
            vec![Type::Text],
        );
        let finished = session
            .query(&finished, &[])?
            .into_iter()
            .map(|row| Cells::new(row).text())
            .collect::<StoreResult<BTreeSet<_>>>()?;
        let events = statement(
            session,
            "SELECT e.\"event\" FROM @lineage_event e WHERE e.\"run\" IS NULL
             OR NOT EXISTS (SELECT 1 FROM @lineage_event f
                 WHERE f.\"run\" = e.\"run\" AND f.\"last\")",
            vec![Type::Text],
        );
        let events = session
            .query(&events, &[])?
            .into_iter()
            .map(|row| Cells::new(row).text())
            .collect::<StoreResult<BTreeSet<_>>>()?;
        Ok(Self { finished, events })
    }

    fn pending<'a>(
        &self,
        candidates: &'a [LineageMember],
    ) -> impl Iterator<Item = &'a LineageMember> + use<'a, '_> {
        let mut seen = BTreeSet::new();
        candidates.iter().filter(move |m| {
            m.run
                .as_ref()
                .is_none_or(|run| !self.finished.contains(run))
                && !self.events.contains(&m.event)
                && seen.insert(m.event.as_str())
        })
    }
}

fn open_batch(session: &mut dyn Session) -> StoreResult<Option<String>> {
    let open = select(
        &session.dialect(),
        "lineage_batch",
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

fn load_batch(session: &mut dyn Session, batch: &str) -> StoreResult<Option<LineageBatch>> {
    let statement_ = select(&session.dialect(), "lineage_batch", "WHERE \"batch\" = ?1");
    let Some(row) = session.query(&statement_, &[Param::Text(batch)])?.pop() else {
        return Ok(None);
    };
    let mut c = Cells::new(row);
    let batch_id = c.text()?;
    let incarnation = c.text()?;
    let reserved_at_ms = c.int()?;
    let manifest = match (c.opt_text()?, c.opt_int()?) {
        (Some(sha256), Some(size)) => Some(LineagePin {
            sha256,
            size: u64::try_from(size).map_err(|_| corrupt("manifest size"))?,
        }),
        (None, None) => None,
        _ => return Err(corrupt("half-recorded manifest pin")),
    };
    let members = statement(
        session,
        "SELECT \"event\", \"run\", \"last\" FROM @lineage_event WHERE \"batch\" = ?1
         ORDER BY \"event\"",
        vec![Type::Text, Type::Text, Type::Bool],
    );
    let members = session
        .query(&members, &[Param::Text(batch)])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(LineageMember {
                event: c.text()?,
                run: c.opt_text()?,
                last: c.bool()?,
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;
    let batch = LineageBatch {
        batch_id,
        incarnation,
        reserved_at_ms,
        members,
        manifest,
    };
    if batch.members.is_empty()
        || LineageBatch::identity(&batch.incarnation, &batch.members) != batch.batch_id
    {
        return Err(corrupt("stored batch does not match its members"));
    }
    Ok(Some(batch))
}

/// The stored batch `batch`, or `None`.
pub fn lineage_batch(session: &mut dyn Session, batch: &str) -> StoreResult<Option<LineageBatch>> {
    if !valid_digest(batch) {
        return Err(corrupt("batch id is not a digest"));
    }
    deployment(session)?;
    load_batch(session, batch)
}

/// Whether a [`reserve_lineage`] would return a batch: one is open, or a
/// candidate is not reserved yet. Reads only.
pub fn pending_lineage(
    session: &mut dyn Session,
    candidates: &[LineageMember],
) -> StoreResult<bool> {
    deployment(session)?;
    if open_batch(session)?.is_some() {
        return Ok(true);
    }
    let reserved = Reserved::load(session)?;
    Ok(reserved.pending(candidates).next().is_some())
}

/// In a write session: resume the one unacknowledged batch, or reserve at
/// most `limit` of `candidates`, in their order, that are not reserved yet
/// under a new batch. `Ok(None)` when there is nothing to emit. The
/// candidates are offered again whole each time; a resumed batch ignores
/// them.
pub fn reserve_lineage(
    session: &mut dyn Session,
    candidates: &[LineageMember],
    limit: u32,
) -> StoreResult<Option<LineageBatch>> {
    if !(1..=MAX_LINEAGE_BATCH).contains(&limit) {
        return Err(corrupt("batch limit out of range"));
    }
    if !candidates.iter().all(valid_member) {
        return Err(corrupt("candidate is not a valid event"));
    }
    let deployment = deployment(session)?;
    session.exclusive(LINEAGE_LOCK)?;
    if let Some(open) = open_batch(session)? {
        return load_batch(session, &open);
    }
    let reserved = Reserved::load(session)?;
    let mut members: Vec<LineageMember> = reserved
        .pending(candidates)
        .take(limit as usize)
        .cloned()
        .collect();
    if members.is_empty() {
        return Ok(None);
    }
    members.sort();
    let incarnation = deployment.incarnation;
    let batch_id = LineageBatch::identity(&incarnation, &members);
    let now = session.now_ms()?;
    let dialect = session.dialect();
    session.execute(
        &render(
            &dialect,
            "INSERT INTO @lineage_batch (\"batch\", \"incarnation\", \"reserved_at_ms\")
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
        "INSERT INTO @lineage_event (\"event\", \"run\", \"last\", \"batch\")
         VALUES (?1, ?2, ?3, ?4)",
    );
    for member in &members {
        session.execute(
            &insert,
            &[
                Param::Text(&member.event),
                member.run.as_deref().map_or(Param::Null, Param::Text),
                Param::Bool(member.last),
                Param::Text(&batch_id),
            ],
        )?;
    }
    Ok(Some(LineageBatch {
        batch_id,
        incarnation,
        reserved_at_ms: now,
        members,
        manifest: None,
    }))
}

/// In a write session: record the manifest pin of the published batch
/// `batch`, idempotently. A pin, once recorded, never changes.
pub fn acknowledge_lineage(
    session: &mut dyn Session,
    batch: &str,
    pin: &LineagePin,
) -> StoreResult<()> {
    if !valid_digest(batch) || !valid_digest(&pin.sha256) {
        return Err(corrupt("acknowledgement is not a digest"));
    }
    deployment(session)?;
    session.exclusive(LINEAGE_LOCK)?;
    let stored = load_batch(session, batch)?
        .ok_or_else(|| corrupt("acknowledged batch was never reserved"))?;
    match &stored.manifest {
        Some(stored) if stored == pin => return Ok(()),
        Some(_) => {
            return Err(StoreError::Conflict(
                "lineage batch was acknowledged with another manifest".into(),
            ));
        }
        None => {}
    }
    let size = i64::try_from(pin.size).map_err(|_| corrupt("manifest size"))?;
    let dialect = session.dialect();
    if session.execute(
        &render(
            &dialect,
            "UPDATE @lineage_batch SET \"manifest_sha256\" = ?2, \"manifest_size\" = ?3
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
            "lineage batch acknowledged concurrently".into(),
        ));
    }
    Ok(())
}

/// Acknowledged batches and their events, and the open batch: what
/// `rflow lineage emit` reports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LineageCounts {
    pub acknowledged_batches: i64,
    pub acknowledged_events: i64,
    pub open_batch: Option<String>,
}

pub fn lineage_counts(session: &mut dyn Session) -> StoreResult<LineageCounts> {
    deployment(session)?;
    let counts = statement(
        session,
        "SELECT (SELECT count(*) FROM @lineage_batch WHERE \"manifest_sha256\" IS NOT NULL),
            (SELECT count(*) FROM @lineage_event e JOIN @lineage_batch b
                ON b.\"batch\" = e.\"batch\" WHERE b.\"manifest_sha256\" IS NOT NULL)",
        vec![Type::Int, Type::Int],
    );
    let row = session
        .query(&counts, &[])?
        .pop()
        .ok_or_else(|| corrupt("count"))?;
    let mut c = Cells::new(row);
    Ok(LineageCounts {
        acknowledged_batches: c.int()?,
        acknowledged_events: c.int()?,
        open_batch: open_batch(session)?,
    })
}
