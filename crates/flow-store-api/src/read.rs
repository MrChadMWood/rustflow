//! One reader over the v2 schema for both SQL backends.
//!
//! Catalog export, `inspect`, history export and the OpenLineage emitter all
//! read through this module. The statements are written once, over the table
//! description in [`crate::schema`], and rendered for the backend's dialect:
//! `@table` becomes the (schema-qualified) table and `?N` the backend's
//! placeholder. A backend supplies only a [`Session`]: run a statement in its
//! open transaction and return cells by the declared column types.
//!
//! A [`Session`] is one transaction. Read sessions are one snapshot (SQLite
//! deferred transaction, PostgreSQL REPEATABLE READ READ ONLY); write
//! sessions are the backend's write transaction (SQLite `BEGIN IMMEDIATE`,
//! PostgreSQL READ COMMITTED). Every function here checks the deployment's
//! format marker first and changes nothing in a deployment it refuses.

use crate::orders::{OrderDecisionRow, OrderMarkRow, OrderMemberRow, OrderStreamRow, OrderUnitRow};
use crate::rows::*;
use crate::schema::{self, FORMAT, Type};
use crate::{Intent, StoreError, StoreResult};
use flow_model::native_history::{ObjectPin, OutcomeBatch, OutcomeEvent};
use flow_model::native_task::{Deployment, InvocationId, MAX_DISCOVERY_PAGE, valid_digest};
use std::collections::BTreeMap;

mod capture;
pub use capture::{CaptureRecords, MAX_SNAPSHOT_RECORD};

/// How statements are spelled for a backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Dialect {
    Sqlite,
    /// The deployment's schema name.
    Postgres(String),
}

/// One result cell, typed by the statement's declared column type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cell {
    Null,
    Int(i64),
    Bool(bool),
    Text(String),
    Bytes(Vec<u8>),
}

/// One bound parameter.
#[derive(Clone, Copy, Debug)]
pub enum Param<'a> {
    Text(&'a str),
    Int(i64),
    Bool(bool),
    Bytes(&'a [u8]),
    Null,
}

/// A statement rendered for one dialect, with the declared type of each
/// result column (`Serial` reads as `Int`).
#[derive(Clone, Debug)]
pub struct Statement {
    pub sql: String,
    pub columns: Vec<Type>,
}

/// One open transaction of a backend.
pub trait Session {
    fn dialect(&self) -> Dialect;
    /// The store clock: PostgreSQL database time, SQLite host time.
    fn now_ms(&mut self) -> StoreResult<i64>;
    fn query(&mut self, statement: &Statement, params: &[Param<'_>])
    -> StoreResult<Vec<Vec<Cell>>>;
    /// A write; returns the number of rows changed.
    fn execute(&mut self, sql: &str, params: &[Param<'_>]) -> StoreResult<u64>;
    /// Serialise every writer that names `key` until this transaction ends.
    /// SQLite's `BEGIN IMMEDIATE` already does; PostgreSQL takes a
    /// transaction-scoped advisory lock.
    fn exclusive(&mut self, key: &str) -> StoreResult<()>;
}

/// A store that opens [`Session`]s: `flow_store::v2::SqliteStore` and
/// `flow_store_postgres::v2::PostgresStore`. A session commits only when its
/// body succeeds. Use [`session`] for a typed result.
pub trait Sessions {
    fn run_session(
        &mut self,
        intent: Intent,
        body: &mut dyn FnMut(&mut dyn Session) -> StoreResult<()>,
    ) -> StoreResult<()>;
}

/// Run `body` in one transaction of `store` and return its result.
pub fn session<S: Sessions + ?Sized, T>(
    store: &mut S,
    intent: Intent,
    body: impl FnOnce(&mut dyn Session) -> StoreResult<T>,
) -> StoreResult<T> {
    let mut body = Some(body);
    let mut out = None;
    store.run_session(intent, &mut |session| {
        let body = body
            .take()
            .ok_or_else(|| corrupt("session body ran twice"))?;
        out = Some(body(session)?);
        Ok(())
    })?;
    out.ok_or_else(|| corrupt("session body did not run"))
}

/// Render `@table` and `?N` for `dialect`. Statement text never contains
/// `@` or `?` otherwise.
pub fn render(dialect: &Dialect, sql: &str) -> String {
    let mut out = String::with_capacity(sql.len() + 32);
    for c in sql.chars() {
        match c {
            '@' => {
                if let Dialect::Postgres(schema) = dialect {
                    out.push('"');
                    out.push_str(schema);
                    out.push_str("\".");
                }
            }
            '?' if matches!(dialect, Dialect::Postgres(_)) => out.push('$'),
            other => out.push(other),
        }
    }
    out
}

/// Every column of `table` in description order, and their types.
pub(crate) fn columns(table: &str) -> (String, Vec<Type>) {
    let table = schema::table(table).expect("described table");
    let names = table
        .columns
        .iter()
        .map(|column| format!("\"{}\"", column.name))
        .collect::<Vec<_>>()
        .join(", ");
    (
        names,
        table.columns.iter().map(|column| column.ty).collect(),
    )
}

/// `SELECT <all columns> FROM @table <tail>` for `dialect`.
pub(crate) fn select(dialect: &Dialect, table: &str, tail: &str) -> Statement {
    let (names, types) = columns(table);
    Statement {
        sql: render(dialect, &format!("SELECT {names} FROM @{table} {tail}")),
        columns: types,
    }
}

fn corrupt(what: &str) -> StoreError {
    StoreError::Corrupt(what.to_owned())
}

/// ` AND <run> is not a run of one of `flows``, its parameters numbered
/// from `first`: what history export leaves out of a flow whose override
/// turns it off (`flow_engine::generation`). Empty when `flows` is.
pub(crate) fn not_of_flows(run: &str, flows: &[String], first: usize) -> String {
    if flows.is_empty() {
        return String::new();
    }
    let listed = (first..first + flows.len())
        .map(|n| format!("?{n}"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        " AND NOT EXISTS (SELECT 1 FROM @run x WHERE x.\"run\" = {run} AND x.\"flow\" IN ({listed}))"
    )
}

/// Typed access to one result row.
pub(crate) struct Cells(std::vec::IntoIter<Cell>);

impl Cells {
    pub(crate) fn new(row: Vec<Cell>) -> Self {
        Self(row.into_iter())
    }
    pub(crate) fn next(&mut self) -> StoreResult<Cell> {
        self.0.next().ok_or_else(|| corrupt("short result row"))
    }
    pub(crate) fn text(&mut self) -> StoreResult<String> {
        match self.next()? {
            Cell::Text(text) => Ok(text),
            _ => Err(corrupt("expected text")),
        }
    }
    pub(crate) fn opt_text(&mut self) -> StoreResult<Option<String>> {
        match self.next()? {
            Cell::Text(text) => Ok(Some(text)),
            Cell::Null => Ok(None),
            _ => Err(corrupt("expected text")),
        }
    }
    pub(crate) fn int(&mut self) -> StoreResult<i64> {
        match self.next()? {
            Cell::Int(value) => Ok(value),
            _ => Err(corrupt("expected integer")),
        }
    }
    pub(crate) fn opt_int(&mut self) -> StoreResult<Option<i64>> {
        match self.next()? {
            Cell::Int(value) => Ok(Some(value)),
            Cell::Null => Ok(None),
            _ => Err(corrupt("expected integer")),
        }
    }
    pub(crate) fn bool(&mut self) -> StoreResult<bool> {
        match self.next()? {
            Cell::Bool(value) => Ok(value),
            _ => Err(corrupt("expected boolean")),
        }
    }
    pub(crate) fn bytes(&mut self) -> StoreResult<Vec<u8>> {
        match self.next()? {
            Cell::Bytes(value) => Ok(value),
            _ => Err(corrupt("expected bytes")),
        }
    }
    pub(crate) fn opt_bytes(&mut self) -> StoreResult<Option<Vec<u8>>> {
        match self.next()? {
            Cell::Bytes(value) => Ok(Some(value)),
            Cell::Null => Ok(None),
            _ => Err(corrupt("expected bytes")),
        }
    }
    pub(crate) fn word<T>(&mut self, parse: fn(&str) -> Option<T>) -> StoreResult<T> {
        let text = self.text()?;
        parse(&text).ok_or_else(|| StoreError::Corrupt(format!("unknown stored word {text:?}")))
    }
}

/// The deployment row, refused unless it carries [`FORMAT`].
pub fn deployment(session: &mut dyn Session) -> StoreResult<DeploymentRow> {
    let statement = select(&session.dialect(), "deployment", "WHERE \"singleton\" = 1");
    let mut rows = session.query(&statement, &[])?;
    let Some(row) = rows.pop() else {
        return Err(StoreError::Format {
            found: "no deployment".into(),
        });
    };
    let mut c = Cells::new(row);
    c.int()?;
    let row = DeploymentRow {
        namespace: c.text()?,
        incarnation: c.text()?,
        active: c.bool()?,
        format: c.int()?,
        limits: c.bool()?,
    };
    if row.format != FORMAT {
        return Err(StoreError::Format {
            found: format!("execution format {}", row.format),
        });
    }
    Ok(row)
}

/// An output's metadata; the value bytes stay in the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputMeta {
    pub commit: String,
    pub slot: String,
    pub codec_contract: String,
    pub representation: Representation,
    /// The artifact store of an external value.
    pub store: Option<String>,
    pub size: i64,
    pub digest: String,
    /// When value retention let the value go.
    pub expired_at_ms: Option<i64>,
    /// The encoding an inline value of the default value registry announces
    /// in its leading tag ([`VALUE_FORMATS`]); `None` for any other value,
    /// including every external one. Matched in the statement, so no value
    /// byte leaves the store.
    pub format: Option<String>,
}

/// The leading tags of the default value registry's binary encodings
/// (`rflow._values`) and the format each names. A default value without
/// one is `value/1` JSON text.
pub const VALUE_FORMATS: [(&[u8], &str); 2] = [
    (b"\0rustflow:arrow/1\0", "arrow/1"),
    (b"\0rustflow:npy/1\0", "npy/1"),
];

/// `CASE` over an inline value's leading bytes: the [`VALUE_FORMATS`] name
/// it starts with, else NULL.
fn format_case(dialect: &Dialect) -> String {
    let mut sql = String::from("CASE");
    for (tag, name) in VALUE_FORMATS {
        let hex: String = tag.iter().map(|b| format!("{b:02x}")).collect();
        let literal = match dialect {
            Dialect::Sqlite => format!("X'{hex}'"),
            Dialect::Postgres(_) => format!("'\\x{hex}'::bytea"),
        };
        sql.push_str(&format!(
            " WHEN substr(o.\"bytes\", 1, {}) = {literal} THEN '{name}'",
            tag.len()
        ));
    }
    sql.push_str(" END");
    sql
}

/// One `event_outbox` row with its sequence and export state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub seq: i64,
    pub event: EventRow,
    pub exported: bool,
    pub batch: Option<String>,
}

/// The deployment's secret version key. Exports publish
/// [`VersionKey::id`] of a value's content digest, never the digest itself:
/// a digest lets anyone who can guess a small value confirm the guess,
/// while the keyed ID needs the key. Equal values of one deployment share an
/// ID; IDs of different deployments differ. The key is never printed.
#[derive(Clone, PartialEq, Eq)]
pub struct VersionKey([u8; 32]);

/// The domain tag of a published value version ID.
pub const VERSION_TAG: &[u8] = b"rustflow/value-version/v1";
/// The domain tag of a published outcome ID: the keyed form of an
/// acceptance's outcome digest, which is computed from its values'
/// content digests and so would confirm a guessed value as well.
pub const OUTCOME_TAG: &[u8] = b"rustflow/outcome-version/v1";

impl VersionKey {
    pub fn new(key: [u8; 32]) -> Self {
        Self(key)
    }

    /// The published version ID of a value whose content digest is
    /// `digest` (`sha256:` and 64 hexadecimal digits): HMAC-SHA256 under the
    /// key of `rustflow/value-version/v1`, NUL and the digest's 32 bytes,
    /// as its first 32 hexadecimal digits (128 bits).
    pub fn id(&self, digest: &str) -> String {
        self.keyed(VERSION_TAG, digest)
    }

    /// The published ID of an acceptance whose outcome digest is `digest`:
    /// as [`Self::id`] under `rustflow/outcome-version/v1`.
    pub fn outcome(&self, digest: &str) -> String {
        self.keyed(OUTCOME_TAG, digest)
    }

    fn keyed(&self, tag: &[u8], digest: &str) -> String {
        let bytes = digest
            .strip_prefix("sha256:")
            .and_then(decode_hex)
            .unwrap_or_else(|| digest.as_bytes().to_vec());
        let mut message = Vec::with_capacity(tag.len() + 1 + bytes.len());
        message.extend_from_slice(tag);
        message.push(0);
        message.extend_from_slice(&bytes);
        let mac = flow_model::identity::hmac_sha256(&self.0, &message);
        flow_model::identity::hex(&mac[..16])
    }
}

impl std::fmt::Debug for VersionKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("VersionKey(..)")
    }
}

fn decode_hex(text: &str) -> Option<Vec<u8>> {
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    (0..64)
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).ok())
        .collect()
}

/// The deployment's version key.
pub fn version_key(session: &mut dyn Session) -> StoreResult<VersionKey> {
    let statement = select(&session.dialect(), "version_key", "WHERE \"singleton\" = 1");
    let row = session
        .query(&statement, &[])?
        .pop()
        .ok_or_else(|| corrupt("deployment without a version key"))?;
    let mut c = Cells::new(row);
    c.int()?;
    let key = decode_hex(&c.text()?).ok_or_else(|| corrupt("version key is not 32 bytes"))?;
    Ok(VersionKey(
        key.try_into()
            .map_err(|_| corrupt("version key is not 32 bytes"))?,
    ))
}

/// What a snapshot covers.
#[derive(Clone, Copy, Debug)]
pub enum Scope<'a> {
    Deployment,
    Run(&'a str),
}

/// Every core row of a deployment, or of one run, read in one transaction.
/// Rows are ordered by key: runs by run, invocations and edges by
/// `(run, task, ..)`, attempts by `(run, task, epoch)`, acceptances by
/// `(run, task)`, outputs by `(commit, slot)`, events by `seq`.
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub deployment: DeploymentRow,
    /// The deployment's first incarnation (`deployment_incarnation`, the
    /// earliest activation, ties by incarnation). Unlike
    /// `deployment.incarnation` it does not change when the deployment, or
    /// a copy restored from it, is activated again, so it identifies the
    /// deployment across activations.
    pub origin: String,
    /// Store clock when the snapshot was read.
    pub read_at_ms: i64,
    /// The key of the version IDs an export publishes.
    pub versions: VersionKey,
    pub workers: Vec<WorkerRow>,
    pub runs: Vec<RunRow>,
    pub invocations: Vec<InvocationRow>,
    pub edges: Vec<EdgeRow>,
    pub attempts: Vec<AttemptRow>,
    pub acceptances: Vec<AcceptanceRow>,
    pub outputs: Vec<OutputMeta>,
    /// Asset materializations, ascending by `(run, task, asset,
    /// partition)`.
    pub materializations: Vec<MaterializationRow>,
    /// Check results, ascending by `(run, task, check)`.
    pub check_results: Vec<CheckResultRow>,
    /// Observed schemas of accepted outputs, ascending by
    /// `(commit, slot)`.
    pub output_schemas: Vec<OutputSchemaRow>,
    /// The observed schemas `output_schemas` name, by digest.
    pub schemas: BTreeMap<String, ObservedSchemaRow>,
    pub events: Vec<Event>,
    /// Stored plan documents of the runs' revisions, by revision.
    pub plans: BTreeMap<String, Vec<u8>>,
    /// Tombstones of runs retention removed or is removing, by run. A run
    /// with a tombstone has no row in any other field, also while its rows
    /// are being deleted (`expiring`), so a reader never sees part of it.
    pub tombstones: Vec<RunTombstoneRow>,
    /// Automations, by name. A run scope holds only the
    /// automation that started the run.
    pub automations: Vec<AutomationRow>,
    /// Automation requests, by `(automation, key)`; a run scope holds only
    /// the run's own.
    pub automation_requests: Vec<AutomationRequestRow>,
    /// Automation evaluations, by `(automation, evaluation)`; none in a
    /// run scope.
    pub automation_evaluations: Vec<AutomationEvaluationRow>,
    /// Ordered streams, by name: every stream, or in a run scope those the
    /// run's invocations occupy.
    pub order_streams: Vec<OrderStreamRow>,
    /// Stream units with their facts, by `(stream, position)`: every
    /// unit, or in a run scope the units the run's invocations occupy.
    pub order_units: Vec<OrderUnitRow>,
    /// Operator marks, by `(stream, at_ms, position, action, digest)`;
    /// none in a run scope.
    pub order_marks: Vec<OrderMarkRow>,
    /// Which units each invocation occupies, by `(run, task, stream,
    /// position)`.
    pub order_members: Vec<OrderMemberRow>,
    /// Guard 9's retained decisions, by `(run, task, epoch, kind)`.
    pub order_decisions: Vec<OrderDecisionRow>,
    /// Each run's pinned selection per domain, by `(run, domain)`.
    pub run_partitions: Vec<crate::partitions::RunPartitionRow>,
    /// Each invocation's pinned asset input slices, by `(run, task,
    /// parameter, partition key)`.
    pub asset_inputs: Vec<crate::partitions::AssetInputRow>,
    /// Partition domains, by name: every domain, or in a run scope those
    /// the run pins and those its assets bind.
    pub partition_domains: Vec<crate::partitions::PartitionDomainRow>,
    /// Asset bindings to domains, by asset: every binding, or in a run
    /// scope those of the assets its records and inputs name.
    pub asset_partitions: Vec<crate::partitions::AssetPartitionRow>,
    /// Every registered flow's stored document, by name: the effective
    /// values `rflow project apply` stored, opaque here. An export reads
    /// the flow's `generate.*` overrides from it
    /// (`flow_engine::generation::FlowExports`).
    pub flows: Vec<FlowDocument>,
    /// Sources and their polls, consumers and their applications, and
    /// imported lineage ([`CaptureRecords`]): every row, or in a run scope
    /// the run's polls and applications with what they name.
    pub capture: CaptureRecords,
}

/// One registered flow and its stored document (`flow.document`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowDocument {
    pub name: String,
    pub document: String,
}

/// Every registered flow's stored document, by name. Reads only.
pub fn flows(session: &mut dyn Session) -> StoreResult<Vec<FlowDocument>> {
    let statement = Statement {
        sql: render(
            &session.dialect(),
            "SELECT \"name\", \"document\" FROM @flow ORDER BY \"name\"",
        ),
        columns: vec![Type::Text, Type::Text],
    };
    session
        .query(&statement, &[])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(FlowDocument {
                name: c.text()?,
                document: c.text()?,
            })
        })
        .collect()
}

impl Snapshot {
    /// Leave out every run `keep` refuses, with every row that is a part
    /// of it, and the plans and observed schemas no remaining row names.
    /// `keep` is given the run and its registered flow. A tombstone or
    /// automation request is kept when `keep` keeps its run.
    pub fn retain_runs(&mut self, keep: impl Fn(&str, Option<&str>) -> bool) {
        let gone: std::collections::BTreeSet<String> = self
            .runs
            .iter()
            .filter(|row| !keep(&row.run, row.flow.as_deref()))
            .map(|row| row.run.clone())
            .collect();
        self.tombstones
            .retain(|row| keep(&row.run, row.flow.as_deref()));
        self.automation_requests.retain(|row| {
            row.run.as_deref().is_none_or(|run| !gone.contains(run))
                && keep(row.run.as_deref().unwrap_or_default(), Some(&row.flow))
        });
        if gone.is_empty() {
            return;
        }
        let gone = |run: &str| gone.contains(run);
        self.runs.retain(|row| !gone(&row.run));
        self.invocations.retain(|row| !gone(&row.id.run));
        self.edges.retain(|row| !gone(&row.run));
        self.attempts.retain(|row| !gone(&row.invocation.run));
        self.acceptances.retain(|row| !gone(&row.invocation.run));
        self.events.retain(|row| !gone(&row.event.run));
        self.materializations.retain(|row| !gone(&row.run));
        self.check_results.retain(|row| !gone(&row.run));
        self.output_schemas.retain(|row| !gone(&row.run));
        self.order_members.retain(|row| !gone(&row.run));
        self.order_decisions.retain(|row| !gone(&row.run));
        self.run_partitions.retain(|row| !gone(&row.run));
        self.asset_inputs.retain(|row| !gone(&row.run));
        self.capture.drop_runs(gone);
        let acceptances = &self.acceptances;
        self.outputs.retain(|row| {
            acceptances
                .iter()
                .any(|acceptance| acceptance.commit == row.commit)
        });
        let runs = &self.runs;
        self.plans
            .retain(|revision, _| runs.iter().any(|run| &run.revision == revision));
        let output_schemas = &self.output_schemas;
        let capture = &self.capture;
        self.schemas.retain(|digest, _| {
            output_schemas.iter().any(|row| &row.schema == digest)
                || capture::poll_schemas(capture).any(|named| named == digest)
        });
    }

    pub fn invocation(&self, run: &str, task: &str) -> Option<&InvocationRow> {
        self.invocations
            .binary_search_by(|row| (row.id.run.as_str(), row.id.task.as_str()).cmp(&(run, task)))
            .ok()
            .map(|at| &self.invocations[at])
    }

    pub fn acceptance(&self, run: &str, task: &str) -> Option<&AcceptanceRow> {
        self.acceptances
            .binary_search_by(|row| {
                (row.invocation.run.as_str(), row.invocation.task.as_str()).cmp(&(run, task))
            })
            .ok()
            .map(|at| &self.acceptances[at])
    }

    /// Attempts of one invocation, ascending by epoch.
    pub fn attempts_of(&self, run: &str, task: &str) -> &[AttemptRow] {
        fn key(row: &AttemptRow) -> (&str, &str) {
            (&row.invocation.run, &row.invocation.task)
        }
        let start = self.attempts.partition_point(|row| key(row) < (run, task));
        let end = self.attempts.partition_point(|row| key(row) <= (run, task));
        &self.attempts[start..end]
    }

    /// Edges into one invocation, ascending by predecessor.
    pub fn edges_into(&self, run: &str, task: &str) -> &[EdgeRow] {
        fn key(row: &EdgeRow) -> (&str, &str) {
            (&row.run, &row.task)
        }
        let start = self.edges.partition_point(|row| key(row) < (run, task));
        let end = self.edges.partition_point(|row| key(row) <= (run, task));
        &self.edges[start..end]
    }

    /// The observed schema of one accepted output, with its schema row.
    pub fn output_schema(
        &self,
        commit: &str,
        slot: &str,
    ) -> Option<(&OutputSchemaRow, &ObservedSchemaRow)> {
        let at = self
            .output_schemas
            .binary_search_by(|row| (row.commit.as_str(), row.slot.as_str()).cmp(&(commit, slot)))
            .ok()?;
        let row = &self.output_schemas[at];
        Some((row, self.schemas.get(&row.schema)?))
    }

    /// The units one invocation occupies, ascending by `(stream,
    /// position)`.
    pub fn members_of(&self, run: &str, task: &str) -> &[OrderMemberRow] {
        fn key(row: &OrderMemberRow) -> (&str, &str) {
            (&row.run, &row.task)
        }
        let start = self
            .order_members
            .partition_point(|row| key(row) < (run, task));
        let end = self
            .order_members
            .partition_point(|row| key(row) <= (run, task));
        &self.order_members[start..end]
    }

    /// Guard 9's decisions of one invocation, ascending by epoch.
    pub fn decisions_of(&self, run: &str, task: &str) -> &[OrderDecisionRow] {
        fn key(row: &OrderDecisionRow) -> (&str, &str) {
            (&row.run, &row.task)
        }
        let start = self
            .order_decisions
            .partition_point(|row| key(row) < (run, task));
        let end = self
            .order_decisions
            .partition_point(|row| key(row) <= (run, task));
        &self.order_decisions[start..end]
    }

    /// One unit of a stream.
    pub fn unit(&self, stream: &str, position: &str) -> Option<&OrderUnitRow> {
        self.order_units
            .binary_search_by(|row| {
                (row.stream.as_str(), row.position.as_str()).cmp(&(stream, position))
            })
            .ok()
            .map(|at| &self.order_units[at])
    }

    /// The units of one stream, ascending by position.
    pub fn units_of(&self, stream: &str) -> &[OrderUnitRow] {
        let start = self
            .order_units
            .partition_point(|row| row.stream.as_str() < stream);
        let end = self
            .order_units
            .partition_point(|row| row.stream.as_str() <= stream);
        &self.order_units[start..end]
    }

    /// One run's pinned selections, ascending by domain.
    pub fn run_partitions_of(&self, run: &str) -> &[crate::partitions::RunPartitionRow] {
        let start = self
            .run_partitions
            .partition_point(|row| row.run.as_str() < run);
        let end = self
            .run_partitions
            .partition_point(|row| row.run.as_str() <= run);
        &self.run_partitions[start..end]
    }

    /// One invocation's pinned asset input slices, ascending by
    /// `(parameter, partition key)`.
    pub fn asset_inputs_of(&self, run: &str, task: &str) -> &[crate::partitions::AssetInputRow] {
        fn key(row: &crate::partitions::AssetInputRow) -> (&str, &str) {
            (&row.run, &row.task)
        }
        let start = self
            .asset_inputs
            .partition_point(|row| key(row) < (run, task));
        let end = self
            .asset_inputs
            .partition_point(|row| key(row) <= (run, task));
        &self.asset_inputs[start..end]
    }

    /// One domain.
    pub fn partition_domain(&self, name: &str) -> Option<&crate::partitions::PartitionDomainRow> {
        self.partition_domains
            .binary_search_by(|row| row.name.as_str().cmp(name))
            .ok()
            .map(|at| &self.partition_domains[at])
    }

    /// One asset's binding to its domain.
    pub fn asset_partition(&self, asset: &str) -> Option<&crate::partitions::AssetPartitionRow> {
        self.asset_partitions
            .binary_search_by(|row| row.asset.as_str().cmp(asset))
            .ok()
            .map(|at| &self.asset_partitions[at])
    }

    pub fn outputs_of(&self, commit: &str) -> &[OutputMeta] {
        let start = self
            .outputs
            .partition_point(|row| row.commit.as_str() < commit);
        let end = self
            .outputs
            .partition_point(|row| row.commit.as_str() <= commit);
        &self.outputs[start..end]
    }
}

/// Read a snapshot. `Ok(None)` when any table holds more than `max_rows`
/// rows in scope: the reader refuses rather than truncates.
pub fn snapshot(
    session: &mut dyn Session,
    scope: Scope<'_>,
    max_rows: usize,
) -> StoreResult<Option<Snapshot>> {
    let deployment = deployment(session)?;
    let read_at_ms = session.now_ms()?;
    let versions = version_key(session)?;
    let dialect = session.dialect();
    let origin_statement = select(
        &dialect,
        "deployment_incarnation",
        "ORDER BY \"activated_at_ms\", \"incarnation\" LIMIT 1",
    );
    let origin = match session.query(&origin_statement, &[])?.pop() {
        Some(row) => Cells::new(row).text()?,
        None => return Err(corrupt("deployment without an incarnation")),
    };
    let limit = i64::try_from(max_rows.saturating_add(1)).unwrap_or(i64::MAX);
    let (filter, run) = match scope {
        Scope::Deployment => ("", None),
        Scope::Run(run) => ("WHERE \"run\" = ?2", Some(run)),
    };
    let params: Vec<Param<'_>> = match run {
        None => vec![Param::Int(limit)],
        Some(run) => vec![Param::Int(limit), Param::Text(run)],
    };
    let mut load = |table: &str, order: &str| -> StoreResult<Option<Vec<Vec<Cell>>>> {
        let statement = select(
            &dialect,
            table,
            &format!("{filter} ORDER BY {order} LIMIT ?1"),
        );
        let rows = session.query(&statement, &params)?;
        Ok((rows.len() <= max_rows).then_some(rows))
    };
    macro_rules! load {
        ($table:expr, $order:expr) => {
            match load($table, $order)? {
                Some(rows) => rows,
                None => return Ok(None),
            }
        };
    }
    let tombstones = load!("run_tombstone", "\"run\"")
        .into_iter()
        .map(crate::retention::tombstone_row)
        .collect::<StoreResult<Vec<_>>>()?;
    let runs = load!("run", "\"run\"")
        .into_iter()
        .map(run_row)
        .collect::<StoreResult<Vec<_>>>()?;
    let invocations = load!("invocation", "\"run\", \"task\"")
        .into_iter()
        .map(invocation_row)
        .collect::<StoreResult<Vec<_>>>()?;
    let edges = load!("edge", "\"run\", \"task\", \"predecessor\", \"binding\"")
        .into_iter()
        .map(edge_row)
        .collect::<StoreResult<Vec<_>>>()?;
    let revision = |run: &str, task: &str| -> StoreResult<String> {
        invocations
            .binary_search_by(|row| (row.id.run.as_str(), row.id.task.as_str()).cmp(&(run, task)))
            .map(|at| invocations[at].id.revision.clone())
            .map_err(|_| corrupt("row of an unknown invocation"))
    };
    let mut attempts = Vec::new();
    for row in load!("attempt", "\"run\", \"task\", \"epoch\"") {
        attempts.push(attempt_row(row, &revision)?);
    }
    let mut acceptances = Vec::new();
    for row in load!("acceptance", "\"run\", \"task\"") {
        acceptances.push(acceptance_row(row, &revision)?);
    }
    let materializations = load!(
        "materialization",
        "\"run\", \"task\", \"asset\", \"partition_key\", \"commit_id\""
    )
    .into_iter()
    .map(materialization_row)
    .collect::<StoreResult<Vec<_>>>()?;
    let check_results = load!(
        "check_result",
        "\"run\", \"task\", \"check_name\", \"commit_id\""
    )
    .into_iter()
    .map(check_result_row)
    .collect::<StoreResult<Vec<_>>>()?;
    let output_schemas = load!("output_schema", "\"commit_id\", \"slot\"")
        .into_iter()
        .map(output_schema_row)
        .collect::<StoreResult<Vec<_>>>()?;
    let events = load!("event_outbox", "\"seq\"")
        .into_iter()
        .map(event_row)
        .collect::<StoreResult<Vec<_>>>()?;
    // Automation records: the whole deployment's, or a run's
    // own request (its automation is read below).
    let automation_requests = load!("automation_request", "\"automation\", \"key\"")
        .into_iter()
        .map(crate::automation::request_row)
        .collect::<StoreResult<Vec<_>>>()?;
    let (mut automations, automation_evaluations) = if run.is_none() {
        let automations = load!("automation", "\"name\"")
            .into_iter()
            .map(crate::automation::automation_row)
            .collect::<StoreResult<Vec<_>>>()?;
        let evaluations = load!("automation_evaluation", "\"automation\", \"evaluation\"")
            .into_iter()
            .map(crate::automation::evaluation_row)
            .collect::<StoreResult<Vec<_>>>()?;
        (automations, evaluations)
    } else {
        (Vec::new(), Vec::new())
    };
    // Ordering: the run-keyed rows by scope; streams, units and marks are
    // the deployment's (a run scope reads the units its members occupy
    // below).
    let mut order_members = load!(
        "order_member",
        "\"run\", \"task\", \"stream\", \"position\""
    )
    .into_iter()
    .map(crate::orders::member_row)
    .collect::<StoreResult<Vec<_>>>()?;
    let mut order_decisions = load!("order_decision", "\"run\", \"task\", \"epoch\", \"kind\"")
        .into_iter()
        .map(crate::orders::decision_row)
        .collect::<StoreResult<Vec<_>>>()?;
    // Partitions: the run-keyed pins by scope; domains and bindings are
    // the deployment's (a run scope reads those it names below).
    let mut run_partitions = load!("run_partition", "\"run\", \"domain\"")
        .into_iter()
        .map(crate::partitions::run_partition_row)
        .collect::<StoreResult<Vec<_>>>()?;
    let mut asset_inputs = load!(
        "asset_input",
        "\"run\", \"task\", \"parameter\", \"partition_key\""
    )
    .into_iter()
    .map(crate::partitions::asset_input_row)
    .collect::<StoreResult<Vec<_>>>()?;
    let (mut partition_domains, mut asset_partitions) = if run.is_none() {
        let domains = load!("partition_domain", "\"name\"")
            .into_iter()
            .map(crate::partitions::domain_row)
            .collect::<StoreResult<Vec<_>>>()?;
        let bindings = load!("asset_partition", "\"asset\"")
            .into_iter()
            .map(crate::partitions::asset_partition_row)
            .collect::<StoreResult<Vec<_>>>()?;
        (domains, bindings)
    } else {
        (Vec::new(), Vec::new())
    };
    let (mut order_streams, mut order_units, order_marks) = if run.is_none() {
        let streams = load!("order_stream", "\"stream\"")
            .into_iter()
            .map(crate::orders::stream_row)
            .collect::<StoreResult<Vec<_>>>()?;
        let units = load!("order_unit", "\"stream\", \"position\"")
            .into_iter()
            .map(crate::orders::unit_row)
            .collect::<StoreResult<Vec<_>>>()?;
        let marks = load!(
            "order_mark",
            "\"stream\", \"at_ms\", \"position\", \"action\", \"record_digest\""
        )
        .into_iter()
        .map(crate::orders::mark_row)
        .collect::<StoreResult<Vec<_>>>()?;
        (streams, units, marks)
    } else {
        (Vec::new(), Vec::new(), Vec::new())
    };
    // Outputs and workers are keyed by commit and incarnation; scope them
    // through the rows already read.
    let output_statement = Statement {
        sql: render(
            &dialect,
            &format!(
                "SELECT o.\"commit_id\", o.\"slot\", o.\"codec_contract\", o.\"representation\",
                        o.\"store\", o.\"size\", o.\"digest\", o.\"expired_at_ms\", {}
                 FROM @output o JOIN @acceptance a ON a.\"commit_id\" = o.\"commit_id\"
                 {} ORDER BY o.\"commit_id\", o.\"slot\" LIMIT ?1",
                format_case(&dialect),
                if run.is_some() {
                    "WHERE a.\"run\" = ?2"
                } else {
                    ""
                }
            ),
        ),
        columns: vec![
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Int,
            Type::Text,
            Type::Int,
            Type::Text,
        ],
    };
    let rows = session.query(&output_statement, &params)?;
    if rows.len() > max_rows {
        return Ok(None);
    }
    let outputs = rows
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(OutputMeta {
                commit: c.text()?,
                slot: c.text()?,
                codec_contract: c.text()?,
                representation: c.word(Representation::parse)?,
                store: c.opt_text()?,
                size: c.int()?,
                digest: c.text()?,
                expired_at_ms: c.opt_int()?,
                format: c.opt_text()?,
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;
    let worker_statement = select(&dialect, "worker", "ORDER BY \"incarnation\" LIMIT ?1");
    let rows = session.query(&worker_statement, &[Param::Int(limit)])?;
    if rows.len() > max_rows {
        return Ok(None);
    }
    let mut workers = rows
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(WorkerRow {
                incarnation: c.text()?,
                deployment_incarnation: c.text()?,
                logical_id: c.text()?,
                host: c.text()?,
                registered_at_ms: c.int()?,
                capability_revision: c.text()?,
                drain_requested_at_ms: c.opt_int()?,
                last_seen_at_ms: c.int()?,
                named: c.bool()?,
                exited_at_ms: c.opt_int()?,
            })
        })
        .collect::<StoreResult<Vec<_>>>()?;
    if run.is_some() {
        workers.retain(|worker| {
            attempts
                .iter()
                .any(|attempt| attempt.worker_incarnation == worker.incarnation)
        });
    }
    // Leave out every row of a run that has a tombstone: only an expiring
    // run still has rows, and they are a part of it.
    let (mut runs, mut invocations, mut edges, mut attempts, mut acceptances, mut events) =
        (runs, invocations, edges, attempts, acceptances, events);
    let mut outputs = outputs;
    let mut output_schemas = output_schemas;
    if !tombstones.is_empty() {
        let gone = |run: &str| {
            tombstones
                .binary_search_by(|t| t.run.as_str().cmp(run))
                .is_ok()
        };
        runs.retain(|row| !gone(&row.run));
        invocations.retain(|row| !gone(&row.id.run));
        order_members.retain(|row| !gone(&row.run));
        order_decisions.retain(|row| !gone(&row.run));
        run_partitions.retain(|row| !gone(&row.run));
        asset_inputs.retain(|row| !gone(&row.run));
        edges.retain(|row| !gone(&row.run));
        attempts.retain(|row| !gone(&row.invocation.run));
        acceptances.retain(|row| !gone(&row.invocation.run));
        events.retain(|row| !gone(&row.event.run));
        output_schemas.retain(|row| !gone(&row.run));
        outputs.retain(|row| {
            acceptances
                .iter()
                .any(|acceptance| acceptance.commit == row.commit)
        });
        if run.is_some() {
            workers.retain(|worker| {
                attempts
                    .iter()
                    .any(|attempt| attempt.worker_incarnation == worker.incarnation)
            });
        }
    }
    // A run scope's automation: the one that started the run.
    if run.is_some() {
        let named = select(&dialect, "automation", "WHERE \"name\" = ?1");
        for request in &automation_requests {
            if automations.iter().any(|a| a.name == request.automation) {
                continue;
            }
            if let Some(row) = session
                .query(&named, &[Param::Text(&request.automation)])?
                .into_iter()
                .next()
            {
                automations.push(crate::automation::automation_row(row)?);
            }
        }
        automations.sort_by(|a, b| a.name.cmp(&b.name));
    }
    // A run scope's streams and units: those its invocations occupy.
    if run.is_some() {
        let stream_statement = select(&dialect, "order_stream", "WHERE \"stream\" = ?1");
        let unit_statement = select(
            &dialect,
            "order_unit",
            "WHERE \"stream\" = ?1 AND \"position\" = ?2",
        );
        let mut occupied: Vec<(&str, &str)> = order_members
            .iter()
            .map(|m| (m.stream.as_str(), m.position.as_str()))
            .collect();
        occupied.sort_unstable();
        occupied.dedup();
        for (stream, position) in occupied {
            if order_streams.last().is_none_or(|s| s.stream != stream) {
                order_streams.extend(
                    session
                        .query(&stream_statement, &[Param::Text(stream)])?
                        .into_iter()
                        .map(crate::orders::stream_row)
                        .collect::<StoreResult<Vec<_>>>()?,
                );
            }
            order_units.extend(
                session
                    .query(
                        &unit_statement,
                        &[Param::Text(stream), Param::Text(position)],
                    )?
                    .into_iter()
                    .map(crate::orders::unit_row)
                    .collect::<StoreResult<Vec<_>>>()?,
            );
        }
    }
    // A run scope's bindings (of the assets its records and inputs name)
    // and domains (those it pins and those the bindings name).
    if run.is_some() {
        let binding_statement = select(&dialect, "asset_partition", "WHERE \"asset\" = ?1");
        let mut assets: Vec<&str> = materializations
            .iter()
            .map(|m| m.asset.as_str())
            .chain(asset_inputs.iter().map(|i| i.asset.as_str()))
            .collect();
        assets.sort_unstable();
        assets.dedup();
        for asset in assets {
            asset_partitions.extend(
                session
                    .query(&binding_statement, &[Param::Text(asset)])?
                    .into_iter()
                    .map(crate::partitions::asset_partition_row)
                    .collect::<StoreResult<Vec<_>>>()?,
            );
        }
        let domain_statement = select(&dialect, "partition_domain", "WHERE \"name\" = ?1");
        let mut named: Vec<&str> = run_partitions
            .iter()
            .map(|p| p.domain.as_str())
            .chain(asset_partitions.iter().map(|b| b.domain.as_str()))
            .collect();
        named.sort_unstable();
        named.dedup();
        for name in named {
            partition_domains.extend(
                session
                    .query(&domain_statement, &[Param::Text(name)])?
                    .into_iter()
                    .map(crate::partitions::domain_row)
                    .collect::<StoreResult<Vec<_>>>()?,
            );
        }
    }
    // Plans are immutable rows keyed by revision; one per revision in scope.
    let plan_statement = select(&dialect, "plan", "WHERE \"revision\" = ?1");
    let mut plans = BTreeMap::new();
    for run in &runs {
        if plans.contains_key(&run.revision) {
            continue;
        }
        let row = session
            .query(&plan_statement, &[Param::Text(&run.revision)])?
            .into_iter()
            .next()
            .ok_or_else(|| corrupt("run of an unknown plan"))?;
        let mut c = Cells::new(row);
        c.text()?;
        plans.insert(run.revision.clone(), c.bytes()?);
    }
    let Some(capture) = capture::load(session, scope, max_rows)? else {
        return Ok(None);
    };
    // Observed schemas are immutable rows keyed by digest; one per digest
    // the outputs and polls in scope name.
    let schema_statement = select(&dialect, "observed_schema", "WHERE \"digest\" = ?1");
    let mut schemas = BTreeMap::new();
    let named = output_schemas
        .iter()
        .map(|row| row.schema.as_str())
        .chain(capture::poll_schemas(&capture));
    for digest in named {
        if schemas.contains_key(digest) {
            continue;
        }
        let found = session
            .query(&schema_statement, &[Param::Text(digest)])?
            .into_iter()
            .next()
            .ok_or_else(|| corrupt("schema of an unknown observed schema"))?;
        schemas.insert(digest.to_owned(), observed_schema_row(found)?);
    }
    Ok(Some(Snapshot {
        deployment,
        origin,
        read_at_ms,
        versions,
        workers,
        runs,
        invocations,
        edges,
        attempts,
        acceptances,
        outputs,
        materializations,
        check_results,
        output_schemas,
        schemas,
        events,
        plans,
        tombstones,
        automations,
        automation_requests,
        automation_evaluations,
        order_streams,
        order_units,
        order_marks,
        order_members,
        order_decisions,
        run_partitions,
        asset_inputs,
        partition_domains,
        asset_partitions,
        flows: self::flows(session)?,
        capture,
    }))
}

pub(crate) fn partition(key: String) -> Option<String> {
    (!key.is_empty()).then_some(key)
}

/// A `materialization` row in schema column order.
pub fn materialization_row(row: Vec<Cell>) -> StoreResult<MaterializationRow> {
    let mut c = Cells::new(row);
    Ok(MaterializationRow {
        commit: c.text()?,
        asset: c.text()?,
        partition: partition(c.text()?),
        run: c.text()?,
        task: c.text()?,
        epoch: c.int()?,
        attempt: c.text()?,
        slot: c.text()?,
        size: c.int()?,
        digest: c.text()?,
        accepted_at_ms: c.int()?,
        coverage: c.word(crate::partitions::Coverage::parse)?,
        order_key: c.int()?,
    })
}

/// An `output_schema` row in schema column order.
pub fn output_schema_row(row: Vec<Cell>) -> StoreResult<OutputSchemaRow> {
    let mut c = Cells::new(row);
    Ok(OutputSchemaRow {
        commit: c.text()?,
        slot: c.text()?,
        run: c.text()?,
        task: c.text()?,
        schema: c.text()?,
        rows: c.opt_int()?,
        shape: c.opt_text()?,
    })
}

/// An `observed_schema` row in schema column order.
pub fn observed_schema_row(row: Vec<Cell>) -> StoreResult<ObservedSchemaRow> {
    let mut c = Cells::new(row);
    Ok(ObservedSchemaRow {
        digest: c.text()?,
        format: c.text()?,
        body: c.text()?,
    })
}

/// A `check_result` row in schema column order.
pub fn check_result_row(row: Vec<Cell>) -> StoreResult<CheckResultRow> {
    let mut c = Cells::new(row);
    Ok(CheckResultRow {
        commit: c.text()?,
        check: c.text()?,
        asset: c.text()?,
        partition: partition(c.text()?),
        run: c.text()?,
        task: c.text()?,
        severity: c.word(CheckSeverity::parse)?,
        verdict: c.word(CheckVerdict::parse)?,
        accepted_at_ms: c.int()?,
    })
}

pub(crate) fn run_row(row: Vec<Cell>) -> StoreResult<RunRow> {
    let mut c = Cells::new(row);
    Ok(RunRow {
        run: c.text()?,
        revision: c.text()?,
        parameters: c.text()?,
        created_at_ms: c.int()?,
        deadline_at_ms: c.opt_int()?,
        max_running: c.opt_int()?,
        tasks: c.int()?,
        sealed: c.bool()?,
        cancel_requested_at_ms: c.opt_int()?,
        flow: c.opt_text()?,
        context: c.opt_text()?,
    })
}

fn invocation_row(row: Vec<Cell>) -> StoreResult<InvocationRow> {
    let mut c = Cells::new(row);
    Ok(InvocationRow {
        id: InvocationId {
            run: c.text()?,
            task: c.text()?,
            revision: c.text()?,
        },
        state: c.word(InvocationState::parse)?,
        epoch: c.int()?,
        retries_used: c.int()?,
        not_before_ms: c.int()?,
        deadline_at_ms: c.opt_int()?,
        attempt_timeout_ms: c.opt_int()?,
        definition: c.text()?,
        inputs: c.text()?,
        output_contract: c.text()?,
        output_slots: c.text()?,
        loss_policy: c.word(parse_loss_policy)?,
        queue: c.text()?,
        trigger_rule: c.word(TriggerRule::parse)?,
        retry: c.opt_text()?,
        failure: c.opt_text()?,
        cancel_requested: c.bool()?,
        writes: c.text()?,
        once: c.bool()?,
        placement: c.text()?,
        checkpoint: c.opt_text()?,
        assets: c.text()?,
        gate: c.text()?,
    })
}

fn edge_row(row: Vec<Cell>) -> StoreResult<EdgeRow> {
    let mut c = Cells::new(row);
    Ok(EdgeRow {
        run: c.text()?,
        task: c.text()?,
        predecessor: c.text()?,
        kind: c.word(EdgeKind::parse)?,
        slot: c.opt_text()?,
        parameter: c.opt_text()?,
        optional: c.bool()?,
        binding: c.int()?,
        seen: c.word(PredecessorOutcome::parse)?,
    })
}

fn attempt_row(
    row: Vec<Cell>,
    revision: &dyn Fn(&str, &str) -> StoreResult<String>,
) -> StoreResult<AttemptRow> {
    let mut c = Cells::new(row);
    let id = c.text()?;
    let run = c.text()?;
    let task = c.text()?;
    let revision = revision(&run, &task)?;
    Ok(AttemptRow {
        id,
        invocation: InvocationId {
            run,
            revision,
            task,
        },
        epoch: c.int()?,
        worker_incarnation: c.text()?,
        deployment_incarnation: c.text()?,
        state: c.word(AttemptState::parse)?,
        lease_until_ms: c.int()?,
        started_at_ms: c.int()?,
        ended_at_ms: c.opt_int()?,
        commit: c.opt_text()?,
        status: match c.opt_text()? {
            None => None,
            Some(text) => Some(
                parse_outcome_status(&text)
                    .ok_or_else(|| StoreError::Corrupt(format!("unknown stored word {text:?}")))?,
            ),
        },
        outcome: c.opt_text()?,
        failure_class: c.opt_text()?,
        report: c.bytes()?,
        placement: c.text()?,
    })
}

fn acceptance_row(
    row: Vec<Cell>,
    revision: &dyn Fn(&str, &str) -> StoreResult<String>,
) -> StoreResult<AcceptanceRow> {
    let mut c = Cells::new(row);
    let commit = c.text()?;
    let run = c.text()?;
    let task = c.text()?;
    let revision = revision(&run, &task)?;
    Ok(AcceptanceRow {
        commit,
        invocation: InvocationId {
            run,
            revision,
            task,
        },
        epoch: c.int()?,
        attempt: c.text()?,
        status: c.word(parse_outcome_status)?,
        outcome: c.text()?,
        accepted_at_ms: c.int()?,
    })
}

fn event_row(row: Vec<Cell>) -> StoreResult<Event> {
    let mut c = Cells::new(row);
    let seq = c.int()?;
    let event = EventRow {
        run: c.text()?,
        task: c.text()?,
        epoch: c.int()?,
        kind: c.word(EventKind::parse)?,
        commit: c.opt_text()?,
        at_ms: c.int()?,
    };
    Ok(Event {
        seq,
        event,
        exported: c.bool()?,
        batch: c.opt_text()?,
    })
}

/// Runs of the deployment, ascending, after `after`.
pub fn runs(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<RunRow>> {
    deployment(session)?;
    // Two statements rather than a nullable parameter, whose type
    // PostgreSQL cannot infer.
    let (tail, params) = match after {
        Some(after) => (
            "WHERE \"run\" > ?2 ORDER BY \"run\" LIMIT ?1",
            vec![Param::Int(i64::from(limit)), Param::Text(after)],
        ),
        None => (
            "ORDER BY \"run\" LIMIT ?1",
            vec![Param::Int(i64::from(limit))],
        ),
    };
    let statement = select(&session.dialect(), "run", tail);
    session
        .query(&statement, &params)?
        .into_iter()
        .map(run_row)
        .collect()
}

// History export over `event_outbox` (`PROTOCOLS.md` section 5, "Export
// from SQL to Parquet"). The exported events are the accepted outcomes:
// rows of kind `succeeded` or `failed` that carry the acceptance's commit
// id, identified by that commit id. A reservation names its member rows in
// `event_outbox.batch`, so an event committed after a later one was
// reserved is still unreserved and is taken by the next batch: no
// allocation-order watermark exists to skip it.

/// Lock key that serialises history exporters of one deployment.
const HISTORY_LOCK: &str = "rustflow/history-export";

const OUTCOME_EVENTS: &str = "SELECT a.\"commit_id\", a.\"run\", i.\"revision\", a.\"task\",
    a.\"epoch\", a.\"status\", a.\"outcome\"
    FROM @event_outbox e
    JOIN @acceptance a ON a.\"commit_id\" = e.\"commit_id\"
    JOIN @invocation i ON i.\"run\" = a.\"run\" AND i.\"task\" = a.\"task\"
    WHERE e.\"kind\" IN ('succeeded', 'failed') AND ";

fn outcome_events(
    session: &mut dyn Session,
    batch: Option<&str>,
    limit: u32,
    excluded: &[String],
) -> StoreResult<Vec<OutcomeEvent>> {
    let dialect = session.dialect();
    let filter = match batch {
        Some(_) => "e.\"batch\" = ?2".to_owned(),
        None => format!(
            "e.\"batch\" IS NULL{}",
            not_of_flows("a.\"run\"", excluded, 2)
        ),
    };
    let statement = Statement {
        sql: render(
            &dialect,
            &format!("{OUTCOME_EVENTS}{filter} ORDER BY a.\"commit_id\" LIMIT ?1"),
        ),
        columns: vec![
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Int,
            Type::Text,
            Type::Text,
        ],
    };
    let mut params = vec![Param::Int(i64::from(limit))];
    match batch {
        Some(batch) => params.push(Param::Text(batch)),
        None => params.extend(excluded.iter().map(|flow| Param::Text(flow))),
    }
    session
        .query(&statement, &params)?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(OutcomeEvent {
                event_id: c.text()?,
                invocation: InvocationId {
                    run: c.text()?,
                    revision: c.text()?,
                    task: c.text()?,
                },
                epoch: c.int()?,
                succeeded: c.word(parse_outcome_status)?
                    == flow_model::native_task::OutcomeStatus::Succeeded,
                outcome_digest: c.text()?,
            })
        })
        .collect()
}

/// The stored reservation `batch`, or `None`.
pub fn history_batch(session: &mut dyn Session, batch: &str) -> StoreResult<Option<OutcomeBatch>> {
    if !valid_digest(batch) {
        return Err(corrupt("history batch id is not a digest"));
    }
    let deployment = deployment(session)?;
    load_batch(session, &deployment.namespace, batch)
}

fn load_batch(
    session: &mut dyn Session,
    namespace: &str,
    batch: &str,
) -> StoreResult<Option<OutcomeBatch>> {
    let statement = select(&session.dialect(), "history_batch", "WHERE \"batch\" = ?1");
    let Some(row) = session.query(&statement, &[Param::Text(batch)])?.pop() else {
        return Ok(None);
    };
    let mut c = Cells::new(row);
    c.text()?;
    let incarnation = c.text()?;
    c.int()?;
    let manifest = match (c.opt_text()?, c.opt_int()?) {
        (Some(sha256), Some(size)) => Some(ObjectPin {
            path: OutcomeBatch::manifest_path(batch).ok_or_else(|| corrupt("history batch id"))?,
            sha256,
            size: u64::try_from(size).map_err(|_| corrupt("manifest size"))?,
        }),
        (None, None) => None,
        _ => return Err(corrupt("half-recorded manifest pin")),
    };
    let events = outcome_events(session, Some(batch), MAX_DISCOVERY_PAGE + 1, &[])?;
    let batch = OutcomeBatch {
        batch_id: batch.to_owned(),
        source: Deployment {
            namespace: namespace.to_owned(),
            incarnation,
        },
        events,
        manifest,
    };
    if !batch.is_valid() {
        return Err(corrupt("stored history batch does not match its members"));
    }
    Ok(Some(batch))
}

/// In a write session: resume the one unacknowledged reservation, or
/// reserve at most `limit` unreserved outcome events under a new batch,
/// leaving out the outcomes of runs of the `excluded` flows.
/// `Ok(None)` when there is nothing to export.
pub fn reserve_history(
    session: &mut dyn Session,
    limit: u32,
    excluded: &[String],
) -> StoreResult<Option<OutcomeBatch>> {
    if !(1..=MAX_DISCOVERY_PAGE).contains(&limit) {
        return Err(corrupt("history page limit out of range"));
    }
    let deployment = deployment(session)?;
    session.exclusive(HISTORY_LOCK)?;
    let open = select(
        &session.dialect(),
        "history_batch",
        "WHERE \"manifest_sha256\" IS NULL ORDER BY \"batch\" LIMIT 2",
    );
    let open = session.query(&open, &[])?;
    match open.len() {
        0 => {}
        1 => {
            let id = Cells::new(open.into_iter().next().expect("one row")).text()?;
            return load_batch(session, &deployment.namespace, &id);
        }
        _ => return Err(corrupt("more than one open history reservation")),
    }
    let events = outcome_events(session, None, limit, excluded)?;
    if events.is_empty() {
        return Ok(None);
    }
    let source = Deployment {
        namespace: deployment.namespace.clone(),
        incarnation: deployment.incarnation.clone(),
    };
    let id = OutcomeBatch::identity(&source, &events)
        .ok_or_else(|| corrupt("outcome events are not a valid batch"))?;
    let now = session.now_ms()?;
    let dialect = session.dialect();
    session.execute(
        &render(
            &dialect,
            "INSERT INTO @history_batch (\"batch\", \"incarnation\", \"reserved_at_ms\")
             VALUES (?1, ?2, ?3)",
        ),
        &[
            Param::Text(&id),
            Param::Text(&source.incarnation),
            Param::Int(now),
        ],
    )?;
    let assign = render(
        &dialect,
        "UPDATE @event_outbox SET \"batch\" = ?1
         WHERE \"commit_id\" = ?2 AND \"kind\" IN ('succeeded', 'failed') AND \"batch\" IS NULL",
    );
    for event in &events {
        if session.execute(&assign, &[Param::Text(&id), Param::Text(&event.event_id)])? != 1 {
            return Err(StoreError::Conflict(format!(
                "outcome event {} was reserved concurrently",
                event.event_id
            )));
        }
    }
    Ok(Some(OutcomeBatch {
        batch_id: id,
        source,
        events,
        manifest: None,
    }))
}

/// In a write session: record the published manifest pin of `published`
/// and mark its members exported, idempotently. The stored reservation must
/// equal `published` exactly, and a pin, once recorded, never changes.
pub fn acknowledge_history(session: &mut dyn Session, published: &OutcomeBatch) -> StoreResult<()> {
    let deployment = deployment(session)?;
    session.exclusive(HISTORY_LOCK)?;
    let stored = load_batch(session, &deployment.namespace, &published.batch_id)?
        .ok_or_else(|| corrupt("acknowledged history batch was never reserved"))?;
    let Some(pin) = published.manifest.as_ref() else {
        return Err(corrupt("acknowledgement without a manifest pin"));
    };
    if stored.source != published.source
        || stored.events != published.events
        || stored.manifest.as_ref().is_some_and(|stored| stored != pin)
    {
        return Err(StoreError::Conflict(
            "published history batch differs from its reservation".into(),
        ));
    }
    if stored.manifest.is_some() {
        return Ok(());
    }
    let dialect = session.dialect();
    let size = i64::try_from(pin.size).map_err(|_| corrupt("manifest size"))?;
    if session.execute(
        &render(
            &dialect,
            "UPDATE @history_batch SET \"manifest_sha256\" = ?2, \"manifest_size\" = ?3
             WHERE \"batch\" = ?1 AND \"manifest_sha256\" IS NULL",
        ),
        &[
            Param::Text(&published.batch_id),
            Param::Text(&pin.sha256),
            Param::Int(size),
        ],
    )? != 1
    {
        return Err(StoreError::Conflict(
            "history batch acknowledged concurrently".into(),
        ));
    }
    session.execute(
        &render(
            &dialect,
            "UPDATE @event_outbox SET \"exported\" = ?2 WHERE \"batch\" = ?1",
        ),
        &[Param::Text(&published.batch_id), Param::Bool(true)],
    )?;
    Ok(())
}

/// Number of outcome events not yet reserved by any batch, leaving out
/// those of runs of the `excluded` flows (which history never exports).
pub fn pending_history(session: &mut dyn Session, excluded: &[String]) -> StoreResult<i64> {
    deployment(session)?;
    let statement = Statement {
        sql: render(
            &session.dialect(),
            &format!(
                "SELECT count(*) FROM @event_outbox e
                 WHERE e.\"kind\" IN ('succeeded', 'failed') AND e.\"commit_id\" IS NOT NULL
                   AND e.\"batch\" IS NULL{}",
                not_of_flows("e.\"run\"", excluded, 1)
            ),
        ),
        columns: vec![Type::Int],
    };
    let params: Vec<Param<'_>> = excluded.iter().map(|flow| Param::Text(flow)).collect();
    let row = session
        .query(&statement, &params)?
        .pop()
        .ok_or_else(|| corrupt("count"))?;
    Cells::new(row).int()
}

/// The deployment's unfinished work by why it is not running, at one
/// read: what a worker's `exited` event and `rflow deploy status` report.
/// Each count is of invocations, except `blocked_runs`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pending {
    /// `ready` or `retry_wait` and due now: claimable by some worker unless
    /// its run waits for its flow's active-run limit or no worker may run
    /// it.
    pub ready: i64,
    /// The earliest `not_before_ms` of `ready`, when there is one.
    pub oldest_ready_at_ms: Option<i64>,
    /// Parked for a named limit (a waiter row no wake has woken).
    pub named_limit: i64,
    /// `ready` or `retry_wait` and not due yet: a retry's backoff, a
    /// parked gate wait, a scheduled start.
    pub not_before: i64,
    /// Waiting for predecessors.
    pub waiting: i64,
    pub running: i64,
    pub deferred: i64,
    /// Held for recovery: an operator or a recovery evaluator resolves it.
    pub held: i64,
    /// Runs with an open recovery hold.
    pub blocked_runs: i64,
}

/// [`Pending`], from the partial indexes of the invocation states that are
/// not terminal and the open holds.
pub fn pending(session: &mut dyn Session) -> StoreResult<Pending> {
    deployment(session)?;
    let now_ms = session.now_ms()?;
    let statement = Statement {
        sql: render(
            &session.dialect(),
            "SELECT p.\"reason\", count(*), min(p.\"at\") FROM (
                SELECT CASE
                    WHEN i.\"state\" = 'deferred' THEN 'deferred'
                    WHEN EXISTS (SELECT 1 FROM @limit_waiter w WHERE w.\"run\" = i.\"run\"
                        AND w.\"task\" = i.\"task\" AND w.\"woken_at_ms\" IS NULL) THEN 'named_limit'
                    WHEN i.\"not_before_ms\" > ?1 THEN 'not_before'
                    ELSE 'ready' END AS \"reason\", i.\"not_before_ms\" AS \"at\"
                FROM @invocation i WHERE i.\"state\" IN ('ready', 'retry_wait', 'deferred')
                UNION ALL SELECT 'waiting', NULL FROM @invocation i WHERE i.\"state\" = 'waiting'
                UNION ALL SELECT 'running', NULL FROM @invocation i WHERE i.\"state\" = 'running'
                UNION ALL SELECT 'held', NULL FROM @hold h WHERE h.\"state\" = 'open'
             ) p GROUP BY p.\"reason\"",
        ),
        columns: vec![Type::Text, Type::Int, Type::Int],
    };
    let mut pending = Pending::default();
    for row in session.query(&statement, &[Param::Int(now_ms)])? {
        let mut c = Cells::new(row);
        let reason = c.text()?;
        let count = c.int()?;
        let at = c.opt_int()?;
        match reason.as_str() {
            "ready" => {
                pending.ready = count;
                pending.oldest_ready_at_ms = at;
            }
            "named_limit" => pending.named_limit = count,
            "not_before" => pending.not_before = count,
            "deferred" => pending.deferred = count,
            "waiting" => pending.waiting = count,
            "running" => pending.running = count,
            "held" => pending.held = count,
            other => return Err(corrupt(&format!("pending reason {other}"))),
        }
    }
    let blocked = Statement {
        sql: render(
            &session.dialect(),
            "SELECT count(DISTINCT h.\"run\") FROM @hold h WHERE h.\"state\" = 'open'",
        ),
        columns: vec![Type::Int],
    };
    let row = session
        .query(&blocked, &[])?
        .pop()
        .ok_or_else(|| corrupt("count"))?;
    pending.blocked_runs = Cells::new(row).int()?;
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_ids_are_keyed_stable_short_and_never_print_the_key() {
        let digest = format!("sha256:{}", "ab".repeat(32));
        let key = VersionKey::new([7; 32]);
        let id = key.id(&digest);
        assert_eq!(id, key.id(&digest));
        assert_eq!(id.len(), 32);
        assert!(id.bytes().all(|b| b.is_ascii_hexdigit()) && !digest.contains(&id));
        assert_ne!(id, VersionKey::new([8; 32]).id(&digest));
        assert_ne!(id, key.id(&format!("sha256:{}", "ac".repeat(32))));
        // HMAC over the tag, NUL and the digest's bytes, cut to 128 bits.
        let mut message = VERSION_TAG.to_vec();
        message.push(0);
        message.extend([0xab; 32]);
        let mac = flow_model::identity::hmac_sha256(&[7; 32], &message);
        assert_eq!(id, flow_model::identity::hex(&mac[..16]));
        assert_ne!(key.outcome(&digest), id);
        assert_eq!(format!("{key:?}"), "VersionKey(..)");
    }

    #[test]
    fn statements_render_once_for_both_dialects() {
        let sql = "SELECT \"run\" FROM @run WHERE \"run\" = ?1 LIMIT ?2";
        assert_eq!(
            render(&Dialect::Sqlite, sql),
            "SELECT \"run\" FROM run WHERE \"run\" = ?1 LIMIT ?2"
        );
        assert_eq!(
            render(&Dialect::Postgres("team_a".into()), sql),
            "SELECT \"run\" FROM \"team_a\".run WHERE \"run\" = $1 LIMIT $2"
        );
        let statement = select(&Dialect::Sqlite, "event_outbox", "ORDER BY \"seq\"");
        assert_eq!(
            statement.columns.len(),
            schema::table("event_outbox").unwrap().columns.len()
        );
        assert!(statement.sql.contains("\"batch\""));
    }
}
