//! The capture records of a reader snapshot (CAP-06 of
//! `docs/architecture/capture-consumption.md`): sources with their polls,
//! consumers with their applications and current counts, and the imported
//! OpenLineage occurrences with their imports.
//!
//! These rows belong to a source, a consumer or an import, not to a run, so
//! a run's removal by retention leaves them: a poll or application can name
//! a run that only a tombstone still answers. A run scope holds the polls
//! and applications of that run with the sources and consumers they name,
//! and no imported lineage.

use super::{Cell, Param, Scope, Session, Statement, columns, render, select};
use crate::StoreResult;
use crate::consumers::{ApplicationRow, ConsumerCounts, ConsumerRow};
use crate::lineage_import::{ImportCounts, Occurrence};
use crate::sources::{SourcePollRow, SourceRow};

/// Largest imported record whose bytes a snapshot carries; a larger one
/// keeps its digest and length (`rflow lineage imports show --raw` reads
/// it).
pub const MAX_SNAPSHOT_RECORD: i64 = 64 * 1024;

/// Sources, consumers and imported lineage, each ascending by key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CaptureRecords {
    /// By name.
    pub sources: Vec<SourceRow>,
    /// By `(source, revision)`.
    pub polls: Vec<SourcePollRow>,
    /// By name, with the counts of the current generation.
    pub consumers: Vec<(ConsumerRow, ConsumerCounts)>,
    /// By `(consumer, generation, asset, partition, commit)`.
    pub applications: Vec<ApplicationRow>,
    /// By import; none in a run scope.
    pub imports: Vec<ImportCounts>,
    /// By arrival (`ordinal`); none in a run scope. `raw` is `None` for a
    /// record over [`MAX_SNAPSHOT_RECORD`] bytes.
    pub occurrences: Vec<Occurrence>,
}

impl CaptureRecords {
    pub fn is_empty(&self) -> bool {
        self.sources.is_empty()
            && self.polls.is_empty()
            && self.consumers.is_empty()
            && self.applications.is_empty()
            && self.imports.is_empty()
            && self.occurrences.is_empty()
    }

    /// The polls of one source, ascending by revision.
    pub fn polls_of(&self, source: &str) -> &[SourcePollRow] {
        let start = self.polls.partition_point(|p| p.source.as_str() < source);
        let end = self.polls.partition_point(|p| p.source.as_str() <= source);
        &self.polls[start..end]
    }

    /// The applications of one consumer, ascending by `(generation, asset,
    /// partition, commit)`.
    pub fn applications_of(&self, consumer: &str) -> &[ApplicationRow] {
        let start = self
            .applications
            .partition_point(|a| a.consumer.as_str() < consumer);
        let end = self
            .applications
            .partition_point(|a| a.consumer.as_str() <= consumer);
        &self.applications[start..end]
    }

    /// Leave out the polls and applications of the runs `gone` names.
    pub(crate) fn drop_runs(&mut self, gone: impl Fn(&str) -> bool) {
        self.polls
            .retain(|p| p.run.as_deref().is_none_or(|run| !gone(run)));
        self.applications
            .retain(|a| a.run.as_deref().is_none_or(|run| !gone(run)));
    }
}

fn key(a: &ApplicationRow) -> (&str, i64, &str, Option<&str>, &str) {
    (
        &a.consumer,
        a.generation,
        &a.asset,
        a.partition.as_deref(),
        &a.commit,
    )
}

/// Every row in `scope`, or `None` when a table holds more than `max_rows`
/// rows in it.
pub(super) fn load(
    session: &mut dyn Session,
    scope: Scope<'_>,
    max_rows: usize,
) -> StoreResult<Option<CaptureRecords>> {
    let dialect = session.dialect();
    let limit = i64::try_from(max_rows.saturating_add(1)).unwrap_or(i64::MAX);
    let bounded = |rows: Vec<Vec<Cell>>| (rows.len() <= max_rows).then_some(rows);
    let (filter, run) = match scope {
        Scope::Deployment => ("", None),
        Scope::Run(run) => ("WHERE \"run\" = ?2", Some(run)),
    };
    let params: Vec<Param<'_>> = match run {
        None => vec![Param::Int(limit)],
        Some(run) => vec![Param::Int(limit), Param::Text(run)],
    };
    let query = select(
        &dialect,
        "source_poll",
        &format!("{filter} ORDER BY \"source\", \"revision\" LIMIT ?1"),
    );
    let Some(rows) = bounded(session.query(&query, &params)?) else {
        return Ok(None);
    };
    let polls = rows
        .into_iter()
        .map(crate::sources::poll_row)
        .collect::<StoreResult<Vec<_>>>()?;
    let query = select(
        &dialect,
        "application",
        &format!(
            "{filter} ORDER BY \"consumer\", \"generation\", \"asset\", \"partition_key\",
               \"commit_id\" LIMIT ?1"
        ),
    );
    let Some(rows) = bounded(session.query(&query, &params)?) else {
        return Ok(None);
    };
    let mut applications = rows
        .into_iter()
        .map(crate::consumers::application_row)
        .collect::<StoreResult<Vec<_>>>()?;
    // SQL orders an empty partition key first, as `None` sorts here.
    applications.sort_by(|a, b| key(a).cmp(&key(b)));
    let (sources, consumers) = match run {
        None => {
            let query = select(&dialect, "source", "ORDER BY \"name\" LIMIT ?1");
            let Some(rows) = bounded(session.query(&query, &[Param::Int(limit)])?) else {
                return Ok(None);
            };
            let sources = rows
                .into_iter()
                .map(crate::sources::source_row)
                .collect::<StoreResult<Vec<_>>>()?;
            let query = select(&dialect, "consumer", "ORDER BY \"name\" LIMIT ?1");
            let Some(rows) = bounded(session.query(&query, &[Param::Int(limit)])?) else {
                return Ok(None);
            };
            let consumers = rows
                .into_iter()
                .map(crate::consumers::consumer_row)
                .collect::<StoreResult<Vec<_>>>()?;
            (sources, consumers)
        }
        Some(_) => {
            let mut names: Vec<&str> = polls.iter().map(|p| p.source.as_str()).collect();
            names.dedup();
            let mut sources = Vec::with_capacity(names.len());
            for name in names {
                sources.extend(crate::sources::source(session, name, false)?);
            }
            let mut names: Vec<&str> = applications.iter().map(|a| a.consumer.as_str()).collect();
            names.dedup();
            let mut consumers = Vec::with_capacity(names.len());
            for name in names {
                consumers.extend(crate::consumers::consumer(session, name)?);
            }
            (sources, consumers)
        }
    };
    let mut counted = Vec::with_capacity(consumers.len());
    for consumer in consumers {
        let counts = crate::consumers::counts(session, &consumer.name)?;
        counted.push((consumer, counts));
    }
    let (imports, occurrences) = match run {
        Some(_) => (Vec::new(), Vec::new()),
        None => {
            let imports = crate::lineage_import::imports(session)?;
            if imports.len() > max_rows {
                return Ok(None);
            }
            let Some(occurrences) = occurrences(session, limit, max_rows)? else {
                return Ok(None);
            };
            (imports, occurrences)
        }
    };
    Ok(Some(CaptureRecords {
        sources,
        polls,
        consumers: counted,
        applications,
        imports,
        occurrences,
    }))
}

/// Every occurrence by arrival, its bytes only up to
/// [`MAX_SNAPSHOT_RECORD`].
fn occurrences(
    session: &mut dyn Session,
    limit: i64,
    max_rows: usize,
) -> StoreResult<Option<Vec<Occurrence>>> {
    let (names, types) = columns("lineage_occurrence");
    let names = names.replace(
        "\"raw\"",
        &format!("CASE WHEN \"length\" <= {MAX_SNAPSHOT_RECORD} THEN \"raw\" END"),
    );
    let query = Statement {
        sql: render(
            &session.dialect(),
            &format!("SELECT {names} FROM @lineage_occurrence ORDER BY \"ordinal\" LIMIT ?1"),
        ),
        columns: types,
    };
    let rows = session.query(&query, &[Param::Int(limit)])?;
    if rows.len() > max_rows {
        return Ok(None);
    }
    rows.into_iter()
        .map(crate::lineage_import::occurrence_row)
        .collect::<StoreResult<Vec<_>>>()
        .map(Some)
}

/// The observed schema digests the polls name, for the snapshot's schema
/// map.
pub(super) fn poll_schemas(records: &CaptureRecords) -> impl Iterator<Item = &str> {
    records
        .polls
        .iter()
        .filter_map(|p| p.schema_digest.as_deref())
}
