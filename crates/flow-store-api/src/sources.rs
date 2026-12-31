//! Sources (CAP-01): their rows, loads and writes, written once for both
//! SQL backends as [`crate::limits`] is.
//!
//! A source is a revision and an opaque cursor. A capturing task holds the
//! derived write scope `source` on the source's name, so guard 10 admits
//! one poll of a source at a time; its claim delivers the revision and
//! cursor, and the transaction that accepts its success inserts one
//! `source_poll` row at the next revision and advances the source
//! ([`CaptureMutation`]) after comparing the revision under the scope's
//! anchor (lock 8). An operator reset writes a `reset` poll the same way.
//!
//! Nothing here decides; no statement reads the clock.

use crate::partitions::{insert, int, one, rows, suffix, text};
use crate::read::{Cell, Cells, Param, Session, render, select};
use crate::rows::vocabulary;
use crate::{StoreError, StoreResult};

vocabulary! {
    /// What one poll row records: a poll that landed a batch, a poll that
    /// found nothing new (`covered`), or an operator's reset.
    PollCoverage {
        Batch => "batch",
        Empty => "empty",
        Reset => "reset",
    }
}

/// Longest source name, in bytes.
pub const MAX_SOURCE_NAME: usize = 128;
/// Longest cursor, in bytes: the bound a sensor cursor has.
pub const MAX_CURSOR: usize = 3072;
/// Longest `range` or `gap` document, in bytes.
pub const MAX_DOCUMENT: usize = 4096;

/// One `source` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceRow {
    pub name: String,
    /// 0 until the first accepted poll or reset.
    pub revision: i64,
    pub cursor: Option<String>,
    /// The flow and task of the newest accepted poll.
    pub flow: Option<String>,
    pub task: Option<String>,
    /// The digest of the newest reported schema (`reported/1`).
    pub schema_digest: Option<String>,
    pub created_at_ms: i64,
    pub changed_at_ms: i64,
}

/// One `source_poll` row: the poll or reset that made `revision`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourcePollRow {
    pub source: String,
    pub revision: i64,
    pub coverage: PollCoverage,
    /// The accepting commit; `None` for a reset.
    pub commit: Option<String>,
    pub run: Option<String>,
    pub task: Option<String>,
    pub epoch: Option<i64>,
    /// The cursor after the poll.
    pub cursor: Option<String>,
    /// The bounded JSON document the task chose (a window, offsets).
    pub range: Option<String>,
    /// What the source no longer holds, as the task reported it.
    pub gap: Option<String>,
    pub schema_digest: Option<String>,
    /// The reported schema differs from the newest reported before.
    pub schema_changed: bool,
    /// How many materializations the accepting commit wrote.
    pub landed: i64,
    /// The operator of a reset, and why.
    pub actor: Option<String>,
    pub reason: Option<String>,
    pub accepted_at_ms: i64,
}

/// The writes of sources, one variant of [`crate::Mutation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaptureMutation {
    /// `expect_revision` `None`: insert the source (a conflict when it
    /// exists). Else replace `revision`, `cursor`, `flow`, `task`,
    /// `schema_digest` and `changed_at_ms` expecting the stored revision
    /// (a conflict when it differs). The transaction holds the source's
    /// scope anchor.
    PutSource {
        expect_revision: Option<i64>,
        row: SourceRow,
    },
    /// A conflict when the revision has a poll already.
    InsertPoll(SourcePollRow),
}

/// The checks of `source` (the memory store applies them as the schema
/// does).
pub fn check_source(row: &SourceRow) -> Result<(), &'static str> {
    if row.name.is_empty()
        || row.name.len() > MAX_SOURCE_NAME
        || row.revision < 0
        || row.cursor.as_ref().is_some_and(|c| c.len() > MAX_CURSOR)
    {
        return Err("source");
    }
    Ok(())
}

/// The checks of `source_poll`.
pub fn check_poll(row: &SourcePollRow) -> Result<(), &'static str> {
    let reset = row.coverage == PollCoverage::Reset;
    let document = |doc: &Option<String>| {
        doc.as_ref()
            .is_none_or(|doc| (2..=MAX_DOCUMENT).contains(&doc.len()))
    };
    if row.revision < 1
        || reset != row.commit.is_none()
        || row.commit.is_none() != row.run.is_none()
        || row.commit.is_none() != row.epoch.is_none()
        || row.commit.is_none() == row.actor.is_none()
        || row.cursor.as_ref().is_some_and(|c| c.len() > MAX_CURSOR)
        || !document(&row.range)
        || !document(&row.gap)
        || row.landed < 0
    {
        return Err("source_poll");
    }
    Ok(())
}

pub(crate) fn source_row(row: Vec<Cell>) -> StoreResult<SourceRow> {
    let mut c = Cells::new(row);
    Ok(SourceRow {
        name: c.text()?,
        revision: c.int()?,
        cursor: c.opt_text()?,
        flow: c.opt_text()?,
        task: c.opt_text()?,
        schema_digest: c.opt_text()?,
        created_at_ms: c.int()?,
        changed_at_ms: c.int()?,
    })
}

pub(crate) fn poll_row(row: Vec<Cell>) -> StoreResult<SourcePollRow> {
    let mut c = Cells::new(row);
    Ok(SourcePollRow {
        source: c.text()?,
        revision: c.int()?,
        coverage: c.word(PollCoverage::parse)?,
        commit: c.opt_text()?,
        run: c.opt_text()?,
        task: c.opt_text()?,
        epoch: c.opt_int()?,
        cursor: c.opt_text()?,
        range: c.opt_text()?,
        gap: c.opt_text()?,
        schema_digest: c.opt_text()?,
        schema_changed: c.bool()?,
        landed: c.int()?,
        actor: c.opt_text()?,
        reason: c.opt_text()?,
        accepted_at_ms: c.int()?,
    })
}

/// `Tx::load_source`: one source, locked on PostgreSQL when `lock` (the
/// transaction also holds its scope anchor).
pub fn source(session: &mut dyn Session, name: &str, lock: bool) -> StoreResult<Option<SourceRow>> {
    let tail = format!("WHERE \"name\" = ?1{}", suffix(session, lock));
    let query = select(&session.dialect(), "source", &tail);
    Ok(rows(session, &query, &[Param::Text(name)], source_row)?.pop())
}

/// `Tx::load_sources`: up to `limit` sources named after `after`, ascending.
pub fn sources(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<SourceRow>> {
    let query = select(
        &session.dialect(),
        "source",
        "WHERE \"name\" > ?1 ORDER BY \"name\" LIMIT ?2",
    );
    rows(
        session,
        &query,
        &[
            Param::Text(after.unwrap_or("")),
            Param::Int(i64::from(limit)),
        ],
        source_row,
    )
}

/// `Tx::load_source_polls`: up to `limit` polls of `source` below revision
/// `before` (all when `None`), newest first.
pub fn polls(
    session: &mut dyn Session,
    source: &str,
    before: Option<i64>,
    limit: u32,
) -> StoreResult<Vec<SourcePollRow>> {
    let query = select(
        &session.dialect(),
        "source_poll",
        "WHERE \"source\" = ?1 AND \"revision\" < ?2 ORDER BY \"revision\" DESC LIMIT ?3",
    );
    rows(
        session,
        &query,
        &[
            Param::Text(source),
            Param::Int(before.unwrap_or(i64::MAX)),
            Param::Int(i64::from(limit)),
        ],
        poll_row,
    )
}

/// `Tx::load_source_poll`: the poll a commit's acceptance wrote, if any.
pub fn poll_by_commit(
    session: &mut dyn Session,
    commit: &str,
) -> StoreResult<Option<SourcePollRow>> {
    let query = select(
        &session.dialect(),
        "source_poll",
        "WHERE \"commit_id\" = ?1",
    );
    Ok(rows(session, &query, &[Param::Text(commit)], poll_row)?.pop())
}

/// `Tx::load_observed_schema`.
pub fn observed_schema(
    session: &mut dyn Session,
    digest: &str,
) -> StoreResult<Option<crate::ObservedSchemaRow>> {
    let query = select(
        &session.dialect(),
        "observed_schema",
        "WHERE \"digest\" = ?1",
    );
    let map = |row: Vec<Cell>| {
        let mut c = Cells::new(row);
        Ok(crate::ObservedSchemaRow {
            digest: c.text()?,
            format: c.text()?,
            body: c.text()?,
        })
    };
    Ok(rows(session, &query, &[Param::Text(digest)], map)?.pop())
}

/// Apply one source write in the open transaction.
pub fn apply(session: &mut dyn Session, mutation: &CaptureMutation) -> StoreResult<()> {
    let conflict = |what: &str| StoreError::Conflict(what.to_owned());
    match mutation {
        CaptureMutation::PutSource {
            expect_revision,
            row,
        } => {
            check_source(row).map_err(conflict)?;
            let Some(expect) = expect_revision else {
                return insert(
                    session,
                    "source",
                    &[
                        Param::Text(&row.name),
                        Param::Int(row.revision),
                        text(&row.cursor),
                        text(&row.flow),
                        text(&row.task),
                        text(&row.schema_digest),
                        Param::Int(row.created_at_ms),
                        Param::Int(row.changed_at_ms),
                    ],
                    false,
                )
                .map(drop);
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @source SET \"revision\" = ?2, \"cursor\" = ?3, \"flow\" = ?4,
                    \"task\" = ?5, \"schema_digest\" = ?6, \"changed_at_ms\" = ?7
                 WHERE \"name\" = ?1 AND \"revision\" = ?8",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(&row.name),
                    Param::Int(row.revision),
                    text(&row.cursor),
                    text(&row.flow),
                    text(&row.task),
                    text(&row.schema_digest),
                    Param::Int(row.changed_at_ms),
                    Param::Int(*expect),
                ],
            )?;
            one(changed, || {
                format!("source {} missing or not at revision {expect}", row.name)
            })
        }
        CaptureMutation::InsertPoll(row) => {
            check_poll(row).map_err(conflict)?;
            insert(
                session,
                "source_poll",
                &[
                    Param::Text(&row.source),
                    Param::Int(row.revision),
                    Param::Text(row.coverage.as_str()),
                    text(&row.commit),
                    text(&row.run),
                    text(&row.task),
                    int(row.epoch),
                    text(&row.cursor),
                    text(&row.range),
                    text(&row.gap),
                    text(&row.schema_digest),
                    Param::Bool(row.schema_changed),
                    Param::Int(row.landed),
                    text(&row.actor),
                    text(&row.reason),
                    Param::Int(row.accepted_at_ms),
                ],
                false,
            )
            .map(drop)
        }
    }
}
