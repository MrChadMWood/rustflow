//! Consumers and their applications: rows, loads and writes, written once
//! for both SQL backends as [`crate::limits`] is.
//!
//! A consumer is one task port that reads the versions of an asset nobody
//! has confirmed for it yet. Each version it is given is one `application`
//! row keyed by `(consumer, generation, asset, partition_key, commit_id)`:
//! `admitted` while the dispatch that selected it is unfinished,
//! `confirmed` by its success, `skipped` by an operator (or because a
//! newer version of the slice superseded it), `void` when its dispatch
//! ended without a success (the version is pending again). Pending is
//! derived: a value record of the asset with no application of the
//! current generation other than `void`, at or after the consumer's
//! `start`, and under `versions: latest` the newest of its slice.
//!
//! Nothing here reads the clock or decides which versions a dispatch
//! takes. The consumer's lock (a scope anchor of kind `consumer`) is
//! taken by [`crate::Tx::lock_consumer`] before a selection or an
//! operator change; completions update only rows their own invocation
//! owns and take no consumer lock.

use crate::partitions::{insert, int, one, rows, text};
use crate::read::{Cell, Cells, Param, Session, Statement, materialization_row, render, select};
use crate::rows::{MaterializationRow, vocabulary};
use crate::schema::Type;
use crate::{StoreError, StoreResult};

vocabulary! {
    /// Where one version stands for one consumer generation.
    ApplicationState {
        Admitted => "admitted",
        Confirmed => "confirmed",
        Skipped => "skipped",
        Void => "void",
    }
}

vocabulary! {
    /// Which versions of a slice a consumer reads: only the newest, or
    /// every one in arrival order.
    ConsumerVersions {
        Latest => "latest",
        All => "all",
    }
}

vocabulary! {
    /// `Arrival`: one dispatch at a time takes the oldest pending
    /// versions. `Independent`: dispatches take disjoint versions at once.
    ConsumerOrder {
        Arrival => "arrival",
        Independent => "independent",
    }
}

/// The default and the largest number of versions one dispatch takes.
pub const DEFAULT_LIMIT: i64 = 32;
pub const MAX_LIMIT: i64 = 256;

/// One consumer: its owner port, policy and generation. Written by a
/// project apply and by the first selection; never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerRow {
    pub name: String,
    pub asset: String,
    /// `FLOW.TASK` (or `TASK` of a run of no registered flow) and the
    /// parameter that reads the versions.
    pub task: String,
    pub parameter: String,
    /// Raised by `rflow consumers reprocess`: every version is pending
    /// again for the new generation.
    pub generation: i64,
    pub versions: ConsumerVersions,
    pub order: ConsumerOrder,
    /// Versions accepted before this time are never pending.
    pub start_ms: Option<i64>,
    pub limit: i64,
    /// An empty selection admits the dispatch instead of skipping it.
    pub allow_empty: bool,
    /// The last admission's sequence number in this generation.
    pub sequence: i64,
    pub revision: i64,
    pub created_at_ms: i64,
    pub changed_at_ms: i64,
}

/// One version given to one consumer generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplicationRow {
    pub consumer: String,
    pub generation: i64,
    pub asset: String,
    /// `None` for the whole asset.
    pub partition: Option<String>,
    pub commit: String,
    /// Where the version's value is (`materialization.slot`) and when it
    /// was accepted: its place in the delivery order.
    pub slot: String,
    pub version_at_ms: i64,
    pub state: ApplicationState,
    /// Why a version is `skipped` (`operator`, `superseded`) or `void`
    /// (`failed`, `cancelled`, `retried`), when it is.
    pub reason: Option<String>,
    /// The invocation that selected it; `None` for an operator skip.
    pub run: Option<String>,
    pub task: Option<String>,
    pub epoch: Option<i64>,
    /// The admission's operation identity: the same on every dispatch of
    /// the invocation. `None` for an operator skip.
    pub operation: Option<String>,
    pub sequence: Option<i64>,
    pub admitted_at_ms: i64,
    pub decided_at_ms: Option<i64>,
    /// The commit of the success that confirmed it.
    pub confirmed_commit: Option<String>,
    /// What the body reported with its confirmation.
    pub changed_rows: Option<i64>,
    pub receipt: Option<String>,
}

impl ApplicationRow {
    /// The version's place in the pending order.
    pub fn version(&self) -> (i64, &str, Option<&str>) {
        (self.version_at_ms, &self.commit, self.partition.as_deref())
    }
}

/// The consumer writes, one variant of [`crate::Mutation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsumerMutation {
    /// `expect_revision` `None`: insert. Else replace every mutable
    /// column expecting the stored revision.
    PutConsumer {
        expect_revision: Option<i64>,
        row: ConsumerRow,
    },
    /// `expect_state` `None`: insert, or replace a `void` row of the same
    /// key (the version is given again). Else replace every mutable
    /// column of the row with the key of `row` expecting its state.
    PutApplication {
        expect_state: Option<ApplicationState>,
        row: ApplicationRow,
    },
}

/// A version that is pending for a consumer, with where its value is.
pub type Pending = MaterializationRow;

/// What guard 8 reads of one consumer port of a candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortEvidence {
    pub parameter: String,
    /// The consumer row as stored, or as the admission will first write
    /// it (`stored` false).
    pub consumer: ConsumerRow,
    pub stored: bool,
    /// The versions an earlier admission of this invocation selected and
    /// no outcome has decided yet: the admission's pins.
    pub pinned: Vec<ApplicationRow>,
    /// An `arrival` consumer: the oldest admitted version another
    /// invocation holds, when one does.
    pub holder: Option<ApplicationRow>,
    /// Without pins: the oldest pending versions, at most the port's
    /// limit.
    pub pending: Vec<Pending>,
}

/// What guard 8 reads of a candidate's consumer ports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConsumerContext {
    pub ports: Vec<PortEvidence>,
    /// Another transaction is selecting for one of the consumers now.
    pub contended: bool,
}

/// What `rflow consumers list` and `show` count of one consumer's current
/// generation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConsumerCounts {
    pub pending: i64,
    pub admitted: i64,
    pub confirmed: i64,
    pub skipped: i64,
}

pub(crate) fn consumer_row(row: Vec<Cell>) -> StoreResult<ConsumerRow> {
    let mut c = Cells::new(row);
    Ok(ConsumerRow {
        name: c.text()?,
        asset: c.text()?,
        task: c.text()?,
        parameter: c.text()?,
        generation: c.int()?,
        versions: c.word(ConsumerVersions::parse)?,
        order: c.word(ConsumerOrder::parse)?,
        start_ms: c.opt_int()?,
        limit: c.int()?,
        allow_empty: c.bool()?,
        sequence: c.int()?,
        revision: c.int()?,
        created_at_ms: c.int()?,
        changed_at_ms: c.int()?,
    })
}

pub(crate) fn application_row(row: Vec<Cell>) -> StoreResult<ApplicationRow> {
    let mut c = Cells::new(row);
    Ok(ApplicationRow {
        consumer: c.text()?,
        generation: c.int()?,
        asset: c.text()?,
        partition: crate::read::partition(c.text()?),
        commit: c.text()?,
        slot: c.text()?,
        version_at_ms: c.int()?,
        state: c.word(ApplicationState::parse)?,
        reason: c.opt_text()?,
        run: c.opt_text()?,
        task: c.opt_text()?,
        epoch: c.opt_int()?,
        operation: c.opt_text()?,
        sequence: c.opt_int()?,
        admitted_at_ms: c.int()?,
        decided_at_ms: c.opt_int()?,
        confirmed_commit: c.opt_text()?,
        changed_rows: c.opt_int()?,
        receipt: c.opt_text()?,
    })
}

/// The checks of `consumer` (the memory store applies them as the schema
/// does).
pub fn check_consumer(row: &ConsumerRow) -> Result<(), &'static str> {
    if row.name.is_empty()
        || row.generation < 1
        || !(1..=MAX_LIMIT).contains(&row.limit)
        || row.sequence < 0
        || row.revision < 1
    {
        return Err("consumer");
    }
    Ok(())
}

/// The checks of `application`.
pub fn check_application(row: &ApplicationRow) -> Result<(), &'static str> {
    let owned = row.run.is_some();
    if row.generation < 1
        || row.task.is_some() != owned
        || row.epoch.is_some() != owned
        || row.operation.is_some() != owned
        || row.sequence.is_some() != owned
        || (row.state == ApplicationState::Confirmed) != row.confirmed_commit.is_some()
        || (row.state == ApplicationState::Admitted) == row.decided_at_ms.is_some()
        || (!owned && row.state != ApplicationState::Skipped)
    {
        return Err("application");
    }
    Ok(())
}

/// The value records of `consumer`'s asset that are pending for it, as
/// a predicate over the `materialization` row `m` and the `consumer` row
/// `k`. Shared by the selection, the counts and both retentions.
pub(crate) const PENDING: &str = "m.\"asset\" = k.\"asset\" AND m.\"coverage\" = 'value'
      AND (k.\"start_ms\" IS NULL OR m.\"accepted_at_ms\" >= k.\"start_ms\")
      AND (k.\"versions\" = 'all' OR NOT EXISTS (SELECT 1 FROM @materialization n
          WHERE n.\"asset\" = m.\"asset\" AND n.\"partition_key\" = m.\"partition_key\"
            AND n.\"coverage\" = 'value'
            AND (n.\"accepted_at_ms\" > m.\"accepted_at_ms\"
                 OR (n.\"accepted_at_ms\" = m.\"accepted_at_ms\"
                     AND n.\"commit_id\" > m.\"commit_id\"))))
      AND NOT EXISTS (SELECT 1 FROM @application x
          WHERE x.\"consumer\" = k.\"name\" AND x.\"generation\" = k.\"generation\"
            AND x.\"asset\" = m.\"asset\" AND x.\"partition_key\" = m.\"partition_key\"
            AND x.\"commit_id\" = m.\"commit_id\" AND x.\"state\" <> 'void')";

/// Like [`PENDING`] but counting an `admitted` version as unconsumed too:
/// what keeps a producer's run and values (retention reason `unconsumed`).
pub(crate) const UNCONSUMED: &str = "m.\"asset\" = k.\"asset\" AND m.\"coverage\" = 'value'
      AND (k.\"start_ms\" IS NULL OR m.\"accepted_at_ms\" >= k.\"start_ms\")
      AND (k.\"versions\" = 'all' OR NOT EXISTS (SELECT 1 FROM @materialization n
          WHERE n.\"asset\" = m.\"asset\" AND n.\"partition_key\" = m.\"partition_key\"
            AND n.\"coverage\" = 'value'
            AND (n.\"accepted_at_ms\" > m.\"accepted_at_ms\"
                 OR (n.\"accepted_at_ms\" = m.\"accepted_at_ms\"
                     AND n.\"commit_id\" > m.\"commit_id\"))))
      AND NOT EXISTS (SELECT 1 FROM @application x
          WHERE x.\"consumer\" = k.\"name\" AND x.\"generation\" = k.\"generation\"
            AND x.\"asset\" = m.\"asset\" AND x.\"partition_key\" = m.\"partition_key\"
            AND x.\"commit_id\" = m.\"commit_id\"
            AND x.\"state\" IN ('confirmed', 'skipped'))";

fn statement(session: &dyn Session, sql: &str, columns: Vec<Type>) -> Statement {
    Statement {
        sql: render(&session.dialect(), sql),
        columns,
    }
}

/// `Tx::load_consumer`.
pub fn consumer(session: &mut dyn Session, name: &str) -> StoreResult<Option<ConsumerRow>> {
    let query = select(&session.dialect(), "consumer", "WHERE \"name\" = ?1");
    Ok(rows(session, &query, &[Param::Text(name)], consumer_row)?.pop())
}

/// `Tx::load_consumers`.
pub fn consumers(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<ConsumerRow>> {
    let query = select(
        &session.dialect(),
        "consumer",
        "WHERE \"name\" > ?1 ORDER BY \"name\" LIMIT ?2",
    );
    rows(
        session,
        &query,
        &[
            Param::Text(after.unwrap_or("")),
            Param::Int(i64::from(limit)),
        ],
        consumer_row,
    )
}

/// `Tx::load_pending`.
pub fn pending(session: &mut dyn Session, consumer: &str, limit: u32) -> StoreResult<Vec<Pending>> {
    let (names, types) = crate::read::columns("materialization");
    let names = names
        .split(", ")
        .map(|name| format!("m.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let query = statement(
        session,
        &format!(
            "SELECT {names} FROM @consumer k JOIN @materialization m ON m.\"asset\" = k.\"asset\"
             WHERE k.\"name\" = ?1 AND {PENDING}
             ORDER BY m.\"accepted_at_ms\", m.\"commit_id\", m.\"partition_key\" LIMIT ?2"
        ),
        types,
    );
    rows(
        session,
        &query,
        &[Param::Text(consumer), Param::Int(i64::from(limit))],
        materialization_row,
    )
}

/// `Tx::load_applications`: of `consumer` at `generation`, by `(sequence,
/// asset, partition_key, commit_id)`, after the given position; `owner`
/// keeps only the `admitted` rows of one invocation.
pub fn applications(
    session: &mut dyn Session,
    consumer: &str,
    generation: i64,
    owner: Option<(&str, &str)>,
    limit: u32,
) -> StoreResult<Vec<ApplicationRow>> {
    let (filter, run, task) = match owner {
        Some((run, task)) => (
            "AND \"run\" = ?3 AND \"task\" = ?4 AND \"state\" = 'admitted'",
            run,
            task,
        ),
        None => ("AND ?3 = ?4", "", ""),
    };
    let query = select(
        &session.dialect(),
        "application",
        &format!(
            "WHERE \"consumer\" = ?1 AND \"generation\" = ?2 {filter}
             ORDER BY \"admitted_at_ms\" DESC, \"sequence\" DESC, \"asset\", \"partition_key\",
                \"commit_id\" LIMIT ?5"
        ),
    );
    rows(
        session,
        &query,
        &[
            Param::Text(consumer),
            Param::Int(generation),
            Param::Text(run),
            Param::Text(task),
            Param::Int(i64::from(limit)),
        ],
        application_row,
    )
}

/// `Tx::load_owned_applications`: every `admitted` row one invocation (or
/// every invocation of a run) owns, of any consumer.
pub fn owned(
    session: &mut dyn Session,
    run: &str,
    task: Option<&str>,
) -> StoreResult<Vec<ApplicationRow>> {
    let query = select(
        &session.dialect(),
        "application",
        "WHERE \"run\" = ?1 AND (?2 = '' OR \"task\" = ?2) AND \"state\" = 'admitted'
         ORDER BY \"task\", \"consumer\", \"asset\", \"partition_key\", \"commit_id\"",
    );
    rows(
        session,
        &query,
        &[Param::Text(run), Param::Text(task.unwrap_or(""))],
        application_row,
    )
}

/// `Tx::load_consumer_holders`: up to `most` `admitted` rows of
/// `consumer` at `generation` owned by another invocation than `(run,
/// task)`.
pub fn holders(
    session: &mut dyn Session,
    consumer: &str,
    generation: i64,
    run: &str,
    task: &str,
    most: u32,
) -> StoreResult<Vec<ApplicationRow>> {
    let query = select(
        &session.dialect(),
        "application",
        "WHERE \"consumer\" = ?1 AND \"generation\" = ?2 AND \"state\" = 'admitted'
           AND NOT (\"run\" = ?3 AND \"task\" = ?4)
         ORDER BY \"admitted_at_ms\", \"run\", \"task\" LIMIT ?5",
    );
    rows(
        session,
        &query,
        &[
            Param::Text(consumer),
            Param::Int(generation),
            Param::Text(run),
            Param::Text(task),
            Param::Int(i64::from(most)),
        ],
        application_row,
    )
}

/// `Tx::load_consumer_counts`.
pub fn counts(session: &mut dyn Session, consumer: &str) -> StoreResult<ConsumerCounts> {
    let query = statement(
        session,
        &format!(
            "SELECT
                (SELECT count(*) FROM @materialization m WHERE {PENDING}),
                (SELECT count(*) FROM @application a WHERE a.\"consumer\" = k.\"name\"
                   AND a.\"generation\" = k.\"generation\" AND a.\"state\" = 'admitted'),
                (SELECT count(*) FROM @application a WHERE a.\"consumer\" = k.\"name\"
                   AND a.\"generation\" = k.\"generation\" AND a.\"state\" = 'confirmed'),
                (SELECT count(*) FROM @application a WHERE a.\"consumer\" = k.\"name\"
                   AND a.\"generation\" = k.\"generation\" AND a.\"state\" = 'skipped')
             FROM @consumer k WHERE k.\"name\" = ?1"
        ),
        vec![Type::Int, Type::Int, Type::Int, Type::Int],
    );
    let Some(row) = session.query(&query, &[Param::Text(consumer)])?.pop() else {
        return Ok(ConsumerCounts::default());
    };
    let mut c = Cells::new(row);
    Ok(ConsumerCounts {
        pending: c.int()?,
        admitted: c.int()?,
        confirmed: c.int()?,
        skipped: c.int()?,
    })
}

/// Apply one consumer write in the open transaction.
pub fn apply(session: &mut dyn Session, mutation: &ConsumerMutation) -> StoreResult<()> {
    let conflict = |what: &str| StoreError::Conflict(format!("{what}: check rejected"));
    match mutation {
        ConsumerMutation::PutConsumer {
            expect_revision,
            row,
        } => {
            check_consumer(row).map_err(conflict)?;
            let Some(expect) = expect_revision else {
                let inserted = insert(
                    session,
                    "consumer",
                    &[
                        Param::Text(&row.name),
                        Param::Text(&row.asset),
                        Param::Text(&row.task),
                        Param::Text(&row.parameter),
                        Param::Int(row.generation),
                        Param::Text(row.versions.as_str()),
                        Param::Text(row.order.as_str()),
                        int(row.start_ms),
                        Param::Int(row.limit),
                        Param::Bool(row.allow_empty),
                        Param::Int(row.sequence),
                        Param::Int(row.revision),
                        Param::Int(row.created_at_ms),
                        Param::Int(row.changed_at_ms),
                    ],
                    false,
                )?;
                return one(inserted, || format!("consumer {} exists", row.name));
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @consumer SET \"generation\" = ?2, \"versions\" = ?3, \"order\" = ?4,
                    \"start_ms\" = ?5, \"limit\" = ?6, \"allow_empty\" = ?7, \"sequence\" = ?8,
                    \"revision\" = ?9, \"changed_at_ms\" = ?10
                 WHERE \"name\" = ?1 AND \"revision\" = ?11 AND \"asset\" = ?12
                   AND \"task\" = ?13 AND \"parameter\" = ?14",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(&row.name),
                    Param::Int(row.generation),
                    Param::Text(row.versions.as_str()),
                    Param::Text(row.order.as_str()),
                    int(row.start_ms),
                    Param::Int(row.limit),
                    Param::Bool(row.allow_empty),
                    Param::Int(row.sequence),
                    Param::Int(row.revision),
                    Param::Int(row.changed_at_ms),
                    Param::Int(*expect),
                    Param::Text(&row.asset),
                    Param::Text(&row.task),
                    Param::Text(&row.parameter),
                ],
            )?;
            one(changed, || {
                format!("consumer {} missing or not at revision {expect}", row.name)
            })
        }
        ConsumerMutation::PutApplication { expect_state, row } => {
            check_application(row).map_err(conflict)?;
            let key = row.partition.clone().unwrap_or_default();
            let Some(expect) = expect_state else {
                // A new application, or one of a version whose earlier
                // application ended `void`.
                let (names, _) = crate::read::columns("application");
                let mutable = [
                    "state",
                    "reason",
                    "run",
                    "task",
                    "epoch",
                    "operation",
                    "sequence",
                    "admitted_at_ms",
                    "decided_at_ms",
                    "confirmed_commit",
                    "changed_rows",
                    "receipt",
                ]
                .iter()
                .map(|column| format!("\"{column}\" = excluded.\"{column}\""))
                .collect::<Vec<_>>()
                .join(", ");
                let values = (1..=19)
                    .map(|at| format!("?{at}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = render(
                    &session.dialect(),
                    &format!(
                        "INSERT INTO @application ({names}) VALUES ({values})
                         ON CONFLICT (\"consumer\", \"generation\", \"asset\", \"partition_key\",
                             \"commit_id\")
                         DO UPDATE SET {mutable} WHERE @application.\"state\" = 'void'"
                    ),
                );
                let inserted = session.execute(
                    &sql,
                    &[
                        Param::Text(&row.consumer),
                        Param::Int(row.generation),
                        Param::Text(&row.asset),
                        Param::Text(&key),
                        Param::Text(&row.commit),
                        Param::Text(&row.slot),
                        Param::Int(row.version_at_ms),
                        Param::Text(row.state.as_str()),
                        text(&row.reason),
                        text(&row.run),
                        text(&row.task),
                        int(row.epoch),
                        text(&row.operation),
                        int(row.sequence),
                        Param::Int(row.admitted_at_ms),
                        int(row.decided_at_ms),
                        text(&row.confirmed_commit),
                        int(row.changed_rows),
                        text(&row.receipt),
                    ],
                )?;
                return one(inserted, || {
                    format!("{} is already given to {}", row.commit, row.consumer)
                });
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @application SET \"state\" = ?6, \"reason\" = ?7, \"run\" = ?8,
                    \"task\" = ?9, \"epoch\" = ?10, \"operation\" = ?11, \"sequence\" = ?12,
                    \"admitted_at_ms\" = ?13, \"decided_at_ms\" = ?14,
                    \"confirmed_commit\" = ?15, \"changed_rows\" = ?16, \"receipt\" = ?17
                 WHERE \"consumer\" = ?1 AND \"generation\" = ?2 AND \"asset\" = ?3
                   AND \"partition_key\" = ?4 AND \"commit_id\" = ?5 AND \"state\" = ?18",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(&row.consumer),
                    Param::Int(row.generation),
                    Param::Text(&row.asset),
                    Param::Text(&key),
                    Param::Text(&row.commit),
                    Param::Text(row.state.as_str()),
                    text(&row.reason),
                    text(&row.run),
                    text(&row.task),
                    int(row.epoch),
                    text(&row.operation),
                    int(row.sequence),
                    Param::Int(row.admitted_at_ms),
                    int(row.decided_at_ms),
                    text(&row.confirmed_commit),
                    int(row.changed_rows),
                    text(&row.receipt),
                    Param::Text(expect.as_str()),
                ],
            )?;
            one(changed, || {
                format!(
                    "application of {} to {} missing or not {}",
                    row.commit,
                    row.consumer,
                    expect.as_str()
                )
            })
        }
    }
}
