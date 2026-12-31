//! OpenLineage import over `lineage_import` and `lineage_occurrence`,
//! written once for both SQL backends like [`crate::lineage`].
//!
//! The importer (`lineage.import`, `rflow lineage imports step`) reads the
//! objects of each applied import location; the store cannot. It offers
//! what it read as [`NewOccurrence`]s with the object's new progress, and
//! this module records them in two steps:
//!
//! ```text
//! acknowledge ──► (crash here: the next step projects from raw) ──► project
//!  raw bytes, identity and object progress            the summary of each
//!  in one transaction, if the progress read is        raw occurrence, from
//!  still the stored one                               its stored bytes alone
//! ```
//!
//! An occurrence is identified by where it was read (import, object, byte
//! position), never by payload equality, so a duplicate record is a second
//! occurrence. Progress is the number of bytes consumed through the last
//! complete record and the digest of those bytes: an event-time watermark
//! is never kept, so a late record for an older date is read like any
//! other. Nothing here is task authority: no attempt, materialization or
//! evidence fact is written.

use crate::read::{Cells, Param, Session, Statement, deployment, render, select};
use crate::schema::Type;
use crate::{StoreError, StoreResult};
use flow_model::native_task::valid_digest;

/// Lock key that serialises importers of one deployment.
const IMPORT_LOCK: &str = "rustflow/lineage-import";
/// Most records one acknowledgement records.
pub const MAX_ACK_RECORDS: usize = 1024;
/// Largest record whose raw bytes are kept; a larger one is recorded as
/// invalid with its digest and length only.
pub const MAX_RECORD_BYTES: usize = 1 << 20;
/// Most occurrences one page or projection pass reads.
pub const MAX_OCCURRENCE_PAGE: u32 = 1024;
/// Longest import name and object name.
pub const MAX_IMPORT_NAME: usize = 128;
pub const MAX_OBJECT_NAME: usize = 1024;

/// What an occurrence is.
pub const KINDS: [&str; 4] = ["dataset", "invalid", "job", "run"];

/// The progress of one object of one import.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectProgress {
    pub import: String,
    pub object: String,
    pub location: String,
    /// Bytes consumed through the last complete record.
    pub consumed: u64,
    /// `sha256:` digest of the consumed bytes.
    pub prefix_sha256: String,
    pub records: i64,
    pub created_at_ms: i64,
    pub changed_at_ms: i64,
}

/// One record the importer read, offered for acknowledgement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewOccurrence {
    /// Byte position of the record in its object.
    pub position: u64,
    pub length: u64,
    /// `sha256:` digest of the record's bytes.
    pub sha256: String,
    /// The record's bytes; `None` only for a record over
    /// [`MAX_RECORD_BYTES`].
    pub raw: Option<Vec<u8>>,
    /// One of [`KINDS`].
    pub kind: &'static str,
    /// Why an `invalid` record is invalid; `None` otherwise.
    pub error: Option<String>,
    pub event_type: Option<String>,
    pub event_time: Option<String>,
    pub producer: Option<String>,
    pub run_id: Option<String>,
}

/// One stored occurrence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Occurrence {
    pub import: String,
    pub object: String,
    pub position: i64,
    pub length: i64,
    pub ordinal: i64,
    pub sha256: String,
    pub raw: Option<Vec<u8>>,
    pub kind: String,
    pub error: Option<String>,
    pub event_type: Option<String>,
    pub event_time: Option<String>,
    pub producer: Option<String>,
    pub run_id: Option<String>,
    /// `raw` or `projected`.
    pub state: String,
    pub projection: Option<String>,
    pub imported_at_ms: i64,
    pub projected_at_ms: Option<i64>,
}

impl Occurrence {
    /// `IMPORT/OBJECT@POSITION`: where it was read.
    pub fn id(&self) -> String {
        format!("{}/{}@{}", self.import, self.object, self.position)
    }
}

/// One import as `rflow lineage imports list` shows it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImportCounts {
    pub import: String,
    pub location: String,
    pub objects: i64,
    pub consumed: i64,
    pub occurrences: i64,
    pub invalid: i64,
    /// Acknowledged and not projected yet.
    pub raw: i64,
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(format!("lineage import {what}"))
}

fn statement(session: &dyn Session, sql: &str, columns: Vec<Type>) -> Statement {
    Statement {
        sql: render(&session.dialect(), sql),
        columns,
    }
}

/// An import name or object name the store accepts: printable, not empty,
/// within its bound.
pub fn valid_name(name: &str, max: usize) -> bool {
    !name.is_empty() && name.len() <= max && !name.chars().any(char::is_control)
}

fn progress_row(row: Vec<crate::read::Cell>) -> StoreResult<ObjectProgress> {
    let mut c = Cells::new(row);
    Ok(ObjectProgress {
        import: c.text()?,
        object: c.text()?,
        location: c.text()?,
        consumed: u64::try_from(c.int()?).map_err(|_| corrupt("consumed"))?,
        prefix_sha256: c.text()?,
        records: c.int()?,
        created_at_ms: c.int()?,
        changed_at_ms: c.int()?,
    })
}

pub(crate) fn occurrence_row(row: Vec<crate::read::Cell>) -> StoreResult<Occurrence> {
    let mut c = Cells::new(row);
    Ok(Occurrence {
        import: c.text()?,
        object: c.text()?,
        position: c.int()?,
        length: c.int()?,
        ordinal: c.int()?,
        sha256: c.text()?,
        raw: c.opt_bytes()?,
        kind: c.text()?,
        error: c.opt_text()?,
        event_type: c.opt_text()?,
        event_time: c.opt_text()?,
        producer: c.opt_text()?,
        run_id: c.opt_text()?,
        state: c.text()?,
        projection: c.opt_text()?,
        imported_at_ms: c.int()?,
        projected_at_ms: c.opt_int()?,
    })
}

/// The progress of every object of `import`, in object order.
pub fn progress(session: &mut dyn Session, import: &str) -> StoreResult<Vec<ObjectProgress>> {
    deployment(session)?;
    let rows = select(
        &session.dialect(),
        "lineage_import",
        "WHERE \"import\" = ?1 ORDER BY \"object\"",
    );
    session
        .query(&rows, &[Param::Text(import)])?
        .into_iter()
        .map(progress_row)
        .collect()
}

fn valid_new(record: &NewOccurrence) -> bool {
    valid_digest(&record.sha256)
        && record.length >= 1
        && KINDS.contains(&record.kind)
        && (record.kind == "invalid") == record.error.is_some()
        && record
            .raw
            .as_ref()
            .is_none_or(|raw| raw.len() as u64 == record.length)
        && (record.raw.is_some() || record.kind == "invalid")
}

/// What one acknowledgement records for one object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Acknowledgement<'a> {
    pub import: &'a str,
    pub object: &'a str,
    pub location: &'a str,
    /// The progress the importer read and continued from: `None` for an
    /// object it had not read before.
    pub expect: Option<(u64, &'a str)>,
    /// The new progress: bytes consumed and their digest.
    pub consumed: u64,
    pub prefix_sha256: &'a str,
    /// In position order, each after the expected progress.
    pub records: &'a [NewOccurrence],
}

/// In a write session: record `ack`'s occurrences, raw, and the object's
/// new progress, if the stored progress is still `ack.expect` (`Ok(false)`
/// and nothing written when another importer moved it). An import reads
/// one location: an object of an import recorded at another location is
/// refused as [`StoreError::Conflict`].
pub fn acknowledge(session: &mut dyn Session, ack: &Acknowledgement<'_>) -> StoreResult<bool> {
    if !valid_name(ack.import, MAX_IMPORT_NAME)
        || !valid_name(ack.object, MAX_OBJECT_NAME)
        || ack.location.is_empty()
        || !valid_digest(ack.prefix_sha256)
        || ack.records.len() > MAX_ACK_RECORDS
        || !ack.records.iter().all(valid_new)
    {
        return Err(corrupt("acknowledgement is not valid"));
    }
    let start = ack.expect.map_or(0, |(consumed, _)| consumed);
    let mut next = start;
    for record in ack.records {
        if record.position < next {
            return Err(corrupt("records overlap or precede the progress"));
        }
        next = record.position + record.length;
    }
    if next > ack.consumed || ack.consumed < start {
        return Err(corrupt("progress does not cover the records"));
    }
    deployment(session)?;
    session.exclusive(IMPORT_LOCK)?;
    let located = statement(
        session,
        "SELECT \"location\" FROM @lineage_import WHERE \"import\" = ?1 AND \"location\" <> ?2
         LIMIT 1",
        vec![Type::Text],
    );
    if !session
        .query(
            &located,
            &[Param::Text(ack.import), Param::Text(ack.location)],
        )?
        .is_empty()
    {
        return Err(StoreError::Conflict(format!(
            "lineage import {} read another location before",
            ack.import
        )));
    }
    let stored = select(
        &session.dialect(),
        "lineage_import",
        "WHERE \"import\" = ?1 AND \"object\" = ?2",
    );
    let stored = session
        .query(&stored, &[Param::Text(ack.import), Param::Text(ack.object)])?
        .pop()
        .map(progress_row)
        .transpose()?;
    let current = stored
        .as_ref()
        .map(|row| (row.consumed, row.prefix_sha256.as_str()));
    if current != ack.expect {
        return Ok(false);
    }
    let now = session.now_ms()?;
    let dialect = session.dialect();
    let consumed = i64::try_from(ack.consumed).map_err(|_| corrupt("consumed"))?;
    let records = i64::try_from(ack.records.len()).map_err(|_| corrupt("records"))?;
    match &stored {
        None => {
            session.execute(
                &render(
                    &dialect,
                    "INSERT INTO @lineage_import (\"import\", \"object\", \"location\",
                     \"consumed\", \"prefix_sha256\", \"records\", \"created_at_ms\",
                     \"changed_at_ms\") VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                ),
                &[
                    Param::Text(ack.import),
                    Param::Text(ack.object),
                    Param::Text(ack.location),
                    Param::Int(consumed),
                    Param::Text(ack.prefix_sha256),
                    Param::Int(records),
                    Param::Int(now),
                ],
            )?;
        }
        Some(row) => {
            let old = i64::try_from(row.consumed).map_err(|_| corrupt("consumed"))?;
            if session.execute(
                &render(
                    &dialect,
                    "UPDATE @lineage_import SET \"consumed\" = ?3, \"prefix_sha256\" = ?4,
                     \"records\" = \"records\" + ?5, \"changed_at_ms\" = ?6
                     WHERE \"import\" = ?1 AND \"object\" = ?2 AND \"consumed\" = ?7
                     AND \"prefix_sha256\" = ?8",
                ),
                &[
                    Param::Text(ack.import),
                    Param::Text(ack.object),
                    Param::Int(consumed),
                    Param::Text(ack.prefix_sha256),
                    Param::Int(records),
                    Param::Int(now),
                    Param::Int(old),
                    Param::Text(&row.prefix_sha256),
                ],
            )? != 1
            {
                return Ok(false);
            }
        }
    }
    let highest = statement(
        session,
        "SELECT coalesce(max(\"ordinal\"), 0) FROM @lineage_occurrence",
        vec![Type::Int],
    );
    let mut ordinal = session
        .query(&highest, &[])?
        .pop()
        .map(|row| Cells::new(row).int())
        .transpose()?
        .unwrap_or(0);
    let insert = render(
        &dialect,
        "INSERT INTO @lineage_occurrence (\"import\", \"object\", \"position\", \"length\",
         \"ordinal\", \"sha256\", \"raw\", \"kind\", \"error\", \"event_type\", \"event_time\",
         \"producer\", \"run_id\", \"state\", \"imported_at_ms\")
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, 'raw', ?14)",
    );
    for record in ack.records {
        ordinal += 1;
        session.execute(
            &insert,
            &[
                Param::Text(ack.import),
                Param::Text(ack.object),
                Param::Int(i64::try_from(record.position).map_err(|_| corrupt("position"))?),
                Param::Int(i64::try_from(record.length).map_err(|_| corrupt("length"))?),
                Param::Int(ordinal),
                Param::Text(&record.sha256),
                record.raw.as_deref().map_or(Param::Null, Param::Bytes),
                Param::Text(record.kind),
                text(&record.error),
                text(&record.event_type),
                text(&record.event_time),
                text(&record.producer),
                text(&record.run_id),
                Param::Int(now),
            ],
        )?;
    }
    Ok(true)
}

fn text(value: &Option<String>) -> Param<'_> {
    value.as_deref().map_or(Param::Null, Param::Text)
}

/// Acknowledged occurrences not projected yet, in arrival order: at most
/// `limit` of them.
pub fn pending_projection(session: &mut dyn Session, limit: u32) -> StoreResult<Vec<Occurrence>> {
    if !(1..=MAX_OCCURRENCE_PAGE).contains(&limit) {
        return Err(corrupt("page limit out of range"));
    }
    deployment(session)?;
    let rows = select(
        &session.dialect(),
        "lineage_occurrence",
        &format!("WHERE \"state\" = 'raw' ORDER BY \"ordinal\" LIMIT {limit}"),
    );
    session
        .query(&rows, &[])?
        .into_iter()
        .map(occurrence_row)
        .collect()
}

/// In a write session: record the projection of the raw occurrence
/// `ordinal` (`None` for an invalid record), once. `Ok(false)` when it was
/// projected already.
pub fn record_projection(
    session: &mut dyn Session,
    ordinal: i64,
    projection: Option<&str>,
) -> StoreResult<bool> {
    deployment(session)?;
    let now = session.now_ms()?;
    let dialect = session.dialect();
    Ok(session.execute(
        &render(
            &dialect,
            "UPDATE @lineage_occurrence SET \"state\" = 'projected', \"projection\" = ?2,
             \"projected_at_ms\" = ?3 WHERE \"ordinal\" = ?1 AND \"state\" = 'raw'",
        ),
        &[
            Param::Int(ordinal),
            projection.map_or(Param::Null, Param::Text),
            Param::Int(now),
        ],
    )? == 1)
}

/// A page of the occurrences of `import` after arrival `after`, in arrival
/// order; with `raw` false their bytes are left out.
pub fn occurrences(
    session: &mut dyn Session,
    import: &str,
    after: Option<i64>,
    limit: u32,
    raw: bool,
) -> StoreResult<Vec<Occurrence>> {
    if !(1..=MAX_OCCURRENCE_PAGE).contains(&limit) {
        return Err(corrupt("page limit out of range"));
    }
    deployment(session)?;
    let rows = select(
        &session.dialect(),
        "lineage_occurrence",
        &format!("WHERE \"import\" = ?1 AND \"ordinal\" > ?2 ORDER BY \"ordinal\" LIMIT {limit}"),
    );
    session
        .query(
            &rows,
            &[Param::Text(import), Param::Int(after.unwrap_or(0))],
        )?
        .into_iter()
        .map(|row| {
            occurrence_row(row).map(|mut found| {
                if !raw {
                    found.raw = None;
                }
                found
            })
        })
        .collect()
}

/// Every import with stored progress, in name order, with its counts.
pub fn imports(session: &mut dyn Session) -> StoreResult<Vec<ImportCounts>> {
    deployment(session)?;
    let objects = statement(
        session,
        "SELECT \"import\", min(\"location\"), count(*), CAST(coalesce(sum(\"consumed\"), 0) AS BIGINT)
         FROM @lineage_import GROUP BY \"import\" ORDER BY \"import\"",
        vec![Type::Text, Type::Text, Type::Int, Type::Int],
    );
    let mut out = Vec::new();
    for row in session.query(&objects, &[])? {
        let mut c = Cells::new(row);
        out.push(ImportCounts {
            import: c.text()?,
            location: c.text()?,
            objects: c.int()?,
            consumed: c.int()?,
            ..ImportCounts::default()
        });
    }
    let counts = statement(
        session,
        "SELECT \"import\", count(*),
            CAST(coalesce(sum(CASE WHEN \"kind\" = 'invalid' THEN 1 ELSE 0 END), 0) AS BIGINT),
            CAST(coalesce(sum(CASE WHEN \"state\" = 'raw' THEN 1 ELSE 0 END), 0) AS BIGINT)
         FROM @lineage_occurrence GROUP BY \"import\"",
        vec![Type::Text, Type::Int, Type::Int, Type::Int],
    );
    for row in session.query(&counts, &[])? {
        let mut c = Cells::new(row);
        let import = c.text()?;
        let entry = out
            .iter_mut()
            .find(|entry| entry.import == import)
            .ok_or_else(|| corrupt("occurrence of an import without progress"))?;
        entry.occurrences = c.int()?;
        entry.invalid = c.int()?;
        entry.raw = c.int()?;
    }
    Ok(out)
}

/// Acknowledged occurrences not projected yet, across every import.
pub fn raw_count(session: &mut dyn Session) -> StoreResult<i64> {
    deployment(session)?;
    let count = statement(
        session,
        "SELECT count(*) FROM @lineage_occurrence WHERE \"state\" = 'raw'",
        vec![Type::Int],
    );
    session
        .query(&count, &[])?
        .pop()
        .map(|row| Cells::new(row).int())
        .transpose()?
        .ok_or_else(|| corrupt("count"))
}
