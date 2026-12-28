//! Partitions' loads and writes, written once for both SQL
//! backends, as [`crate::automation`] is: domains, members, asset bindings,
//! a run's selection, pinned asset inputs, slice records and the evaluation
//! export watermark.
//!
//! Nothing here decides and no statement reads the clock. `lock` is the
//! caller's write intent: on PostgreSQL it adds the row lock the load's
//! documentation names (lock 10, `partition_domain`).

mod rows;

pub use rows::*;

use crate::read::{
    Cell, Cells, Dialect, Param, Session, Statement, columns, materialization_row, render, select,
};
use crate::rows::{InvocationState, MaterializationRow};
use crate::schema::Type;
use crate::{StoreError, StoreResult};

pub(crate) fn text<'a>(value: &'a Option<String>) -> Param<'a> {
    value.as_deref().map_or(Param::Null, Param::Text)
}

pub(crate) fn int(value: Option<i64>) -> Param<'static> {
    value.map_or(Param::Null, Param::Int)
}

/// The row lock suffix of a load under a write intent, on PostgreSQL only.
pub(crate) fn suffix(session: &dyn Session, lock: bool) -> &'static str {
    match (session.dialect(), lock) {
        (Dialect::Postgres(_), true) => " FOR UPDATE",
        _ => "",
    }
}

pub(crate) fn insert(
    session: &mut dyn Session,
    table: &str,
    params: &[Param<'_>],
    if_absent: bool,
) -> StoreResult<u64> {
    let (names, types) = columns(table);
    debug_assert_eq!(types.len(), params.len());
    let values = (1..=params.len())
        .map(|at| format!("?{at}"))
        .collect::<Vec<_>>()
        .join(", ");
    let tail = if if_absent {
        " ON CONFLICT DO NOTHING"
    } else {
        ""
    };
    let sql = render(
        &session.dialect(),
        &format!("INSERT INTO @{table} ({names}) VALUES ({values}){tail}"),
    );
    session.execute(&sql, params)
}

pub(crate) fn rows<T>(
    session: &mut dyn Session,
    query: &Statement,
    params: &[Param<'_>],
    map: fn(Vec<Cell>) -> StoreResult<T>,
) -> StoreResult<Vec<T>> {
    session.query(query, params)?.into_iter().map(map).collect()
}

pub(crate) fn one(changed: u64, what: impl FnOnce() -> String) -> StoreResult<()> {
    match changed {
        1 => Ok(()),
        _ => Err(StoreError::Conflict(what())),
    }
}

pub(crate) fn terminal_states() -> String {
    InvocationState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(|state| format!("'{}'", state.as_str()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The request key of one record for an automation fed by records:
/// the lowercase hex SHA-256 of `commit/partition_key` (64 bytes, so every
/// record has a key). `Tx::load_unrequested_materializations` computes the
/// same key in SQL.
pub fn record_key(commit: &str, partition: Option<&str>) -> String {
    crate::automation::sha256_hex(format!("{commit}/{}", partition.unwrap_or("")).as_bytes())
}

fn record_key_sql(dialect: &Dialect) -> String {
    let value = "m.\"commit_id\" || '/' || m.\"partition_key\"";
    match dialect {
        Dialect::Sqlite => format!("{}({value})", crate::automation::SQLITE_SHA256_HEX),
        Dialect::Postgres(_) => format!("encode(sha256(convert_to({value}, 'UTF8')), 'hex')"),
    }
}

/// No newer record of the same slice than `m` (by `(accepted_at_ms,
/// commit_id)`).
const NEWEST: &str = "NOT EXISTS (SELECT 1 FROM @materialization n
      WHERE n.\"asset\" = m.\"asset\" AND n.\"partition_key\" = m.\"partition_key\"
        AND (n.\"accepted_at_ms\" > m.\"accepted_at_ms\"
             OR (n.\"accepted_at_ms\" = m.\"accepted_at_ms\"
                 AND n.\"commit_id\" > m.\"commit_id\")))";

pub(crate) fn domain_row(row: Vec<Cell>) -> StoreResult<PartitionDomainRow> {
    let mut c = Cells::new(row);
    Ok(PartitionDomainRow {
        name: c.text()?,
        kind: c.word(DomainKind::parse)?,
        state: c.word(DomainState::parse)?,
        revision: c.int()?,
        digest: c.text()?,
        document: c.text()?,
        managed_by: c.text()?,
        changed_generation: c.int()?,
        changed_at_ms: c.int()?,
    })
}

pub(crate) fn domain_revision_row(row: Vec<Cell>) -> StoreResult<DomainRevisionRow> {
    let mut c = Cells::new(row);
    Ok(DomainRevisionRow {
        domain: c.text()?,
        revision: c.int()?,
        digest: c.text()?,
        document: c.text()?,
        created_at_ms: c.int()?,
    })
}

pub(crate) fn member_row(row: Vec<Cell>) -> StoreResult<PartitionMemberRow> {
    let mut c = Cells::new(row);
    Ok(PartitionMemberRow {
        domain: c.text()?,
        key: c.text()?,
        added_revision: c.int()?,
        ordinal: c.int()?,
        added_at_ms: c.int()?,
        source: c.text()?,
        retired_revision: c.opt_int()?,
        retired_at_ms: c.opt_int()?,
        retired_reason: c.opt_text()?,
    })
}

pub(crate) fn asset_partition_row(row: Vec<Cell>) -> StoreResult<AssetPartitionRow> {
    let mut c = Cells::new(row);
    Ok(AssetPartitionRow {
        asset: c.text()?,
        domain: c.text()?,
        digest: c.text()?,
        document: c.text()?,
        managed_by: c.text()?,
        changed_generation: c.int()?,
    })
}

pub(crate) fn run_partition_row(row: Vec<Cell>) -> StoreResult<RunPartitionRow> {
    let mut c = Cells::new(row);
    Ok(RunPartitionRow {
        run: c.text()?,
        domain: c.text()?,
        revision: c.int()?,
        selection: c.text()?,
        count: c.int()?,
    })
}

pub(crate) fn asset_input_row(row: Vec<Cell>) -> StoreResult<AssetInputRow> {
    let mut c = Cells::new(row);
    Ok(AssetInputRow {
        run: c.text()?,
        task: c.text()?,
        parameter: c.text()?,
        partition_key: c.text()?,
        asset: c.text()?,
        state: c.word(AssetInputState::parse)?,
        commit: c.opt_text()?,
        slot: c.opt_text()?,
        source_run: c.opt_text()?,
        epoch: c.int()?,
        resolved_at_ms: c.int()?,
    })
}

pub(crate) fn evaluation_batch_row(row: Vec<Cell>) -> StoreResult<EvaluationBatchRow> {
    let mut c = Cells::new(row);
    Ok(EvaluationBatchRow {
        batch: c.text()?,
        automation: c.text()?,
        first_evaluation: c.int()?,
        last_evaluation: c.int()?,
        incarnation: c.text()?,
        reserved_at_ms: c.int()?,
        manifest_sha256: c.opt_text()?,
        manifest_size: c.opt_int()?,
    })
}

fn text_row(row: Vec<Cell>) -> StoreResult<String> {
    Cells::new(row).text()
}

fn page(after: Option<&str>) -> &str {
    after.unwrap_or("")
}

/// `Tx::load_partition_domain`.
pub fn domain(
    session: &mut dyn Session,
    name: &str,
    lock: bool,
) -> StoreResult<Option<PartitionDomainRow>> {
    let tail = format!("WHERE \"name\" = ?1{}", suffix(session, lock));
    let query = select(&session.dialect(), "partition_domain", &tail);
    Ok(rows(session, &query, &[Param::Text(name)], domain_row)?.pop())
}

/// `Tx::load_partition_domains`.
pub fn domains(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<PartitionDomainRow>> {
    let query = select(
        &session.dialect(),
        "partition_domain",
        "WHERE \"name\" > ?1 ORDER BY \"name\" LIMIT ?2",
    );
    let params = [Param::Text(page(after)), Param::Int(i64::from(limit))];
    rows(session, &query, &params, domain_row)
}

/// `Tx::load_partition_domain_revision`.
pub fn domain_revision(
    session: &mut dyn Session,
    domain: &str,
    at_or_before: i64,
) -> StoreResult<Option<DomainRevisionRow>> {
    let query = select(
        &session.dialect(),
        "partition_domain_revision",
        "WHERE \"domain\" = ?1 AND \"revision\" <= ?2 ORDER BY \"revision\" DESC LIMIT 1",
    );
    let params = [Param::Text(domain), Param::Int(at_or_before)];
    Ok(rows(session, &query, &params, domain_revision_row)?.pop())
}

/// `Tx::load_partition_members`.
pub fn members(
    session: &mut dyn Session,
    domain: &str,
    revision: i64,
    after_ordinal: Option<i64>,
    limit: u32,
) -> StoreResult<Vec<PartitionMemberRow>> {
    let query = select(
        &session.dialect(),
        "partition_member",
        "WHERE \"domain\" = ?1 AND \"added_revision\" <= ?2
           AND (\"retired_revision\" IS NULL OR \"retired_revision\" > ?2)
           AND \"ordinal\" > ?3
         ORDER BY \"ordinal\", \"key\" LIMIT ?4",
    );
    let params = [
        Param::Text(domain),
        Param::Int(revision),
        Param::Int(after_ordinal.unwrap_or(i64::MIN)),
        Param::Int(i64::from(limit)),
    ];
    rows(session, &query, &params, member_row)
}

/// `Tx::load_partition_member`.
pub fn member(
    session: &mut dyn Session,
    domain: &str,
    key: &str,
) -> StoreResult<Option<PartitionMemberRow>> {
    let query = select(
        &session.dialect(),
        "partition_member",
        "WHERE \"domain\" = ?1 AND \"key\" = ?2 ORDER BY \"added_revision\" DESC LIMIT 1",
    );
    Ok(rows(
        session,
        &query,
        &[Param::Text(domain), Param::Text(key)],
        member_row,
    )?
    .pop())
}

/// `Tx::load_partition_member_at`.
pub fn member_at(
    session: &mut dyn Session,
    domain: &str,
    key: &str,
    revision: i64,
) -> StoreResult<Option<PartitionMemberRow>> {
    let query = select(
        &session.dialect(),
        "partition_member",
        "WHERE \"domain\" = ?1 AND \"key\" = ?2 AND \"added_revision\" <= ?3
           AND (\"retired_revision\" IS NULL OR \"retired_revision\" > ?3)
         ORDER BY \"added_revision\" DESC LIMIT 1",
    );
    let params = [Param::Text(domain), Param::Text(key), Param::Int(revision)];
    Ok(rows(session, &query, &params, member_row)?.pop())
}

/// `Tx::load_partition_members_last`.
pub fn members_last(
    session: &mut dyn Session,
    domain: &str,
    revision: i64,
    limit: u32,
) -> StoreResult<Vec<PartitionMemberRow>> {
    let query = select(
        &session.dialect(),
        "partition_member",
        "WHERE \"domain\" = ?1 AND \"added_revision\" <= ?2
           AND (\"retired_revision\" IS NULL OR \"retired_revision\" > ?2)
         ORDER BY \"ordinal\" DESC, \"key\" DESC LIMIT ?3",
    );
    let params = [
        Param::Text(domain),
        Param::Int(revision),
        Param::Int(i64::from(limit)),
    ];
    let mut out = rows(session, &query, &params, member_row)?;
    out.reverse();
    Ok(out)
}

/// `Tx::load_partition_member_revision`.
pub fn member_revision(session: &mut dyn Session, domain: &str) -> StoreResult<Option<i64>> {
    let sql = render(
        &session.dialect(),
        "SELECT max(CASE WHEN \"retired_revision\" IS NULL THEN \"added_revision\"
                         ELSE \"retired_revision\" END)
         FROM @partition_member WHERE \"domain\" = ?1",
    );
    let query = Statement {
        sql,
        columns: vec![Type::Int],
    };
    let mut out = session.query(&query, &[Param::Text(domain)])?;
    match out.pop() {
        Some(row) => Cells::new(row).opt_int(),
        None => Ok(None),
    }
}

/// `Tx::load_partition_max_ordinal`.
pub fn max_ordinal(session: &mut dyn Session, domain: &str) -> StoreResult<Option<i64>> {
    let sql = render(
        &session.dialect(),
        "SELECT max(\"ordinal\") FROM @partition_member WHERE \"domain\" = ?1",
    );
    let query = Statement {
        sql,
        columns: vec![Type::Int],
    };
    let mut out = session.query(&query, &[Param::Text(domain)])?;
    match out.pop() {
        Some(row) => Cells::new(row).opt_int(),
        None => Ok(None),
    }
}

/// `Tx::load_asset_partition`.
pub fn asset_partition(
    session: &mut dyn Session,
    asset: &str,
) -> StoreResult<Option<AssetPartitionRow>> {
    let query = select(
        &session.dialect(),
        "asset_partition",
        "WHERE \"asset\" = ?1",
    );
    Ok(rows(session, &query, &[Param::Text(asset)], asset_partition_row)?.pop())
}

/// `Tx::load_asset_partitions`.
pub fn asset_partitions(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<AssetPartitionRow>> {
    let query = select(
        &session.dialect(),
        "asset_partition",
        "WHERE \"asset\" > ?1 ORDER BY \"asset\" LIMIT ?2",
    );
    let params = [Param::Text(page(after)), Param::Int(i64::from(limit))];
    rows(session, &query, &params, asset_partition_row)
}

/// `Tx::load_run_partitions`.
pub fn run_partitions(session: &mut dyn Session, run: &str) -> StoreResult<Vec<RunPartitionRow>> {
    let query = select(
        &session.dialect(),
        "run_partition",
        "WHERE \"run\" = ?1 ORDER BY \"domain\"",
    );
    rows(session, &query, &[Param::Text(run)], run_partition_row)
}

/// `Tx::load_open_run_partitions`.
pub fn open_run_partitions(
    session: &mut dyn Session,
    domain: &str,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<RunPartitionRow>> {
    let tail = format!(
        "p WHERE \"domain\" = ?1 AND \"run\" > ?2
           AND NOT EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"run\" = p.\"run\")
           AND (EXISTS (SELECT 1 FROM @run r WHERE r.\"run\" = p.\"run\" AND NOT r.\"sealed\")
                OR EXISTS (SELECT 1 FROM @invocation i WHERE i.\"run\" = p.\"run\"
                           AND i.\"state\" NOT IN ({})))
         ORDER BY \"run\" LIMIT ?3",
        terminal_states()
    );
    let query = select(&session.dialect(), "run_partition", &tail);
    let params = [
        Param::Text(domain),
        Param::Text(page(after)),
        Param::Int(i64::from(limit)),
    ];
    rows(session, &query, &params, run_partition_row)
}

/// `Tx::load_asset_inputs`.
pub fn asset_inputs(
    session: &mut dyn Session,
    run: &str,
    task: Option<&str>,
) -> StoreResult<Vec<AssetInputRow>> {
    let (filter, params) = match task {
        Some(task) => (
            "AND \"task\" = ?2",
            vec![Param::Text(run), Param::Text(task)],
        ),
        None => ("", vec![Param::Text(run)]),
    };
    let query = select(
        &session.dialect(),
        "asset_input",
        &format!("WHERE \"run\" = ?1 {filter} ORDER BY \"task\", \"parameter\", \"partition_key\""),
    );
    rows(session, &query, &params, asset_input_row)
}

/// `Tx::load_slice_records`.
pub fn slice_records(
    session: &mut dyn Session,
    asset: &str,
    keys: &[String],
) -> StoreResult<Vec<MaterializationRow>> {
    let mut out = Vec::new();
    for chunk in keys.chunks(256) {
        let list = (0..chunk.len())
            .map(|at| format!("?{}", at + 2))
            .collect::<Vec<_>>()
            .join(", ");
        let tail = format!(
            "m WHERE \"asset\" = ?1 AND \"partition_key\" IN ({list}) AND {NEWEST}
             ORDER BY \"partition_key\""
        );
        let query = select(&session.dialect(), "materialization", &tail);
        let mut params = vec![Param::Text(asset)];
        params.extend(chunk.iter().map(|key| Param::Text(key)));
        out.extend(rows(session, &query, &params, materialization_row)?);
    }
    out.sort_by(|a, b| a.partition.cmp(&b.partition));
    out.dedup_by(|a, b| a.partition == b.partition);
    Ok(out)
}

/// `Tx::load_slice_range`.
pub fn slice_range(
    session: &mut dyn Session,
    asset: &str,
    from_order: i64,
    to_order: i64,
    after: Option<(i64, &str)>,
    limit: u32,
) -> StoreResult<Vec<MaterializationRow>> {
    let (after_order, after_key) = after.unwrap_or((i64::MIN, ""));
    let tail = format!(
        "m WHERE \"asset\" = ?1 AND \"order_key\" >= ?2 AND \"order_key\" < ?3
           AND (\"order_key\" > ?4 OR (\"order_key\" = ?4 AND \"partition_key\" > ?5))
           AND {NEWEST}
         ORDER BY \"order_key\", \"partition_key\" LIMIT ?6"
    );
    let query = select(&session.dialect(), "materialization", &tail);
    let params = [
        Param::Text(asset),
        Param::Int(from_order),
        Param::Int(to_order),
        Param::Int(after_order),
        Param::Text(after_key),
        Param::Int(i64::from(limit)),
    ];
    rows(session, &query, &params, materialization_row)
}

/// `Tx::load_unrequested_materializations`.
pub fn unrequested_materializations(
    session: &mut dyn Session,
    automation: &str,
    asset: &str,
    from_ms: i64,
    limit: u32,
) -> StoreResult<Vec<MaterializationRow>> {
    let tail = format!(
        "m WHERE \"asset\" = ?1 AND \"accepted_at_ms\" >= ?2
           AND NOT EXISTS (SELECT 1 FROM @automation_request q
                           WHERE q.\"automation\" = ?3 AND q.\"key\" = {})
         ORDER BY \"accepted_at_ms\", \"commit_id\", \"partition_key\" LIMIT ?4",
        record_key_sql(&session.dialect())
    );
    let query = select(&session.dialect(), "materialization", &tail);
    let params = [
        Param::Text(asset),
        Param::Int(from_ms),
        Param::Text(automation),
        Param::Int(i64::from(limit)),
    ];
    rows(session, &query, &params, materialization_row)
}

/// `Tx::load_slice_mismatches`.
pub fn slice_mismatches(session: &mut dyn Session, limit: u32) -> StoreResult<Vec<String>> {
    let sql = render(
        &session.dialect(),
        "SELECT DISTINCT m.\"asset\" FROM @materialization m
         WHERE (m.\"partition_key\" <> ''
                AND NOT EXISTS (SELECT 1 FROM @asset_partition a WHERE a.\"asset\" = m.\"asset\"))
            OR (m.\"partition_key\" = ''
                AND EXISTS (SELECT 1 FROM @asset_partition a WHERE a.\"asset\" = m.\"asset\"))
         ORDER BY m.\"asset\" LIMIT ?1",
    );
    let query = Statement {
        sql,
        columns: vec![Type::Text],
    };
    rows(session, &query, &[Param::Int(i64::from(limit))], text_row)
}

/// `Tx::load_evaluation_export`.
pub fn evaluation_export(
    session: &mut dyn Session,
    automation: &str,
) -> StoreResult<Option<EvaluationExport>> {
    let sql = render(
        &session.dialect(),
        "SELECT \"evaluation\", \"exported_evaluation\" FROM @automation WHERE \"name\" = ?1",
    );
    let query = Statement {
        sql,
        columns: vec![Type::Int, Type::Int],
    };
    let mut out = session.query(&query, &[Param::Text(automation)])?;
    match out.pop() {
        Some(row) => {
            let mut c = Cells::new(row);
            Ok(Some(EvaluationExport {
                evaluation: c.int()?,
                exported_evaluation: c.int()?,
            }))
        }
        None => Ok(None),
    }
}

/// `Tx::load_evaluation_batch`.
pub fn evaluation_batch(
    session: &mut dyn Session,
    batch: &str,
) -> StoreResult<Option<EvaluationBatchRow>> {
    let query = select(
        &session.dialect(),
        "history_evaluation_batch",
        "WHERE \"batch\" = ?1",
    );
    Ok(rows(session, &query, &[Param::Text(batch)], evaluation_batch_row)?.pop())
}

/// `Tx::load_open_evaluation_batches`.
pub fn open_evaluation_batches(
    session: &mut dyn Session,
    limit: u32,
) -> StoreResult<Vec<EvaluationBatchRow>> {
    let query = select(
        &session.dialect(),
        "history_evaluation_batch",
        "WHERE \"manifest_sha256\" IS NULL ORDER BY \"batch\" LIMIT ?1",
    );
    rows(
        session,
        &query,
        &[Param::Int(i64::from(limit))],
        evaluation_batch_row,
    )
}

/// The checks a memory store applies as the schema does.
pub fn check_member(row: &PartitionMemberRow) -> Result<(), &'static str> {
    if row.added_revision <= 0 || row.key.is_empty() {
        return Err("partition member");
    }
    if row.retired_revision.is_some() != row.retired_at_ms.is_some()
        || row
            .retired_revision
            .is_some_and(|r| r <= row.added_revision)
        || row.retired_reason.as_ref().is_some_and(|reason| {
            row.retired_revision.is_none()
                || reason.is_empty()
                || reason.chars().count() > MAX_RETIRED_REASON_BYTES
        })
    {
        return Err("partition member retirement");
    }
    Ok(())
}

/// The checks of `asset_input` (the memory store applies them as the schema
/// does).
pub fn check_asset_input(row: &AssetInputRow) -> Result<(), &'static str> {
    let pinned = matches!(row.state, AssetInputState::Bound | AssetInputState::Empty);
    if row.epoch <= 0
        || pinned != row.commit.is_some()
        || pinned != row.source_run.is_some()
        || (row.state == AssetInputState::Bound) != row.slot.is_some()
    {
        return Err("asset input");
    }
    Ok(())
}

/// The checks of `history_evaluation_batch`.
pub fn check_evaluation_batch(row: &EvaluationBatchRow) -> Result<(), &'static str> {
    if row.first_evaluation < 0
        || row.last_evaluation <= row.first_evaluation
        || row.manifest_sha256.is_some() != row.manifest_size.is_some()
        || row.manifest_size.is_some_and(|size| size < 0)
    {
        return Err("evaluation batch");
    }
    Ok(())
}

/// The checks of `partition_domain`.
pub fn check_domain(row: &PartitionDomainRow) -> Result<(), &'static str> {
    if row.name.is_empty() || row.name.len() > 63 || row.revision <= 0 || row.changed_generation < 0
    {
        return Err("partition domain");
    }
    Ok(())
}

/// Apply one partition write in the open transaction.
pub fn apply(session: &mut dyn Session, mutation: &PartitionMutation) -> StoreResult<()> {
    match mutation {
        PartitionMutation::PutDomain {
            expect_revision,
            row,
        } => {
            let Some(expect) = expect_revision else {
                insert(
                    session,
                    "partition_domain",
                    &[
                        Param::Text(&row.name),
                        Param::Text(row.kind.as_str()),
                        Param::Text(row.state.as_str()),
                        Param::Int(row.revision),
                        Param::Text(&row.digest),
                        Param::Text(&row.document),
                        Param::Text(&row.managed_by),
                        Param::Int(row.changed_generation),
                        Param::Int(row.changed_at_ms),
                    ],
                    false,
                )?;
                return Ok(());
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @partition_domain SET \"state\" = ?3, \"revision\" = ?4,
                    \"digest\" = ?5, \"document\" = ?6, \"managed_by\" = ?7,
                    \"changed_generation\" = ?8, \"changed_at_ms\" = ?9
                 WHERE \"name\" = ?1 AND \"kind\" = ?2 AND \"revision\" = ?10",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(&row.name),
                    Param::Text(row.kind.as_str()),
                    Param::Text(row.state.as_str()),
                    Param::Int(row.revision),
                    Param::Text(&row.digest),
                    Param::Text(&row.document),
                    Param::Text(&row.managed_by),
                    Param::Int(row.changed_generation),
                    Param::Int(row.changed_at_ms),
                    Param::Int(*expect),
                ],
            )?;
            one(changed, || {
                format!(
                    "partition domain {} missing or not at revision {expect}",
                    row.name
                )
            })
        }
        PartitionMutation::InsertDomainRevision(row) => insert(
            session,
            "partition_domain_revision",
            &[
                Param::Text(&row.domain),
                Param::Int(row.revision),
                Param::Text(&row.digest),
                Param::Text(&row.document),
                Param::Int(row.created_at_ms),
            ],
            false,
        )
        .map(drop),
        PartitionMutation::InsertMember(row) => insert(
            session,
            "partition_member",
            &[
                Param::Text(&row.domain),
                Param::Text(&row.key),
                Param::Int(row.added_revision),
                Param::Int(row.ordinal),
                Param::Int(row.added_at_ms),
                Param::Text(&row.source),
                int(row.retired_revision),
                int(row.retired_at_ms),
                text(&row.retired_reason),
            ],
            false,
        )
        .map(drop),
        PartitionMutation::RetireMember {
            domain,
            key,
            added_revision,
            retired_revision,
            retired_at_ms,
            reason,
        } => {
            let sql = render(
                &session.dialect(),
                "UPDATE @partition_member SET \"retired_revision\" = ?4, \"retired_at_ms\" = ?5,
                   \"retired_reason\" = ?6
                 WHERE \"domain\" = ?1 AND \"key\" = ?2 AND \"added_revision\" = ?3
                   AND \"retired_revision\" IS NULL",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(domain),
                    Param::Text(key),
                    Param::Int(*added_revision),
                    Param::Int(*retired_revision),
                    Param::Int(*retired_at_ms),
                    text(reason),
                ],
            )?;
            one(changed, || {
                format!("partition member {domain}/{key}@{added_revision} missing or retired")
            })
        }
        PartitionMutation::PutAssetPartition {
            expect_generation,
            row,
        } => {
            let Some(expect) = expect_generation else {
                insert(
                    session,
                    "asset_partition",
                    &[
                        Param::Text(&row.asset),
                        Param::Text(&row.domain),
                        Param::Text(&row.digest),
                        Param::Text(&row.document),
                        Param::Text(&row.managed_by),
                        Param::Int(row.changed_generation),
                    ],
                    false,
                )?;
                return Ok(());
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @asset_partition SET \"digest\" = ?3, \"document\" = ?4,
                    \"managed_by\" = ?5, \"changed_generation\" = ?6
                 WHERE \"asset\" = ?1 AND \"domain\" = ?2 AND \"changed_generation\" = ?7",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(&row.asset),
                    Param::Text(&row.domain),
                    Param::Text(&row.digest),
                    Param::Text(&row.document),
                    Param::Text(&row.managed_by),
                    Param::Int(row.changed_generation),
                    Param::Int(*expect),
                ],
            )?;
            one(changed, || {
                format!(
                    "asset partition {} missing, of another domain, or not at generation {expect}",
                    row.asset
                )
            })
        }
        PartitionMutation::InsertRunPartition(row) => insert(
            session,
            "run_partition",
            &[
                Param::Text(&row.run),
                Param::Text(&row.domain),
                Param::Int(row.revision),
                Param::Text(&row.selection),
                Param::Int(row.count),
            ],
            false,
        )
        .map(drop),
        PartitionMutation::InsertAssetInput(row) => insert(
            session,
            "asset_input",
            &[
                Param::Text(&row.run),
                Param::Text(&row.task),
                Param::Text(&row.parameter),
                Param::Text(&row.partition_key),
                Param::Text(&row.asset),
                Param::Text(row.state.as_str()),
                text(&row.commit),
                text(&row.slot),
                text(&row.source_run),
                Param::Int(row.epoch),
                Param::Int(row.resolved_at_ms),
            ],
            false,
        )
        .map(drop),
        PartitionMutation::InsertEvaluationBatch(row) => insert(
            session,
            "history_evaluation_batch",
            &[
                Param::Text(&row.batch),
                Param::Text(&row.automation),
                Param::Int(row.first_evaluation),
                Param::Int(row.last_evaluation),
                Param::Text(&row.incarnation),
                Param::Int(row.reserved_at_ms),
                text(&row.manifest_sha256),
                int(row.manifest_size),
            ],
            false,
        )
        .map(drop),
        PartitionMutation::AcknowledgeEvaluationBatch {
            batch,
            manifest_sha256,
            manifest_size,
        } => {
            let sql = render(
                &session.dialect(),
                "UPDATE @history_evaluation_batch
                 SET \"manifest_sha256\" = ?2, \"manifest_size\" = ?3
                 WHERE \"batch\" = ?1 AND \"manifest_sha256\" IS NULL",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(batch),
                    Param::Text(manifest_sha256),
                    Param::Int(*manifest_size),
                ],
            )?;
            one(changed, || {
                format!("evaluation batch {batch} missing or acknowledged")
            })
        }
        PartitionMutation::SetExportedEvaluation {
            automation,
            expect,
            exported,
        } => {
            let sql = render(
                &session.dialect(),
                "UPDATE @automation SET \"exported_evaluation\" = ?3
                 WHERE \"name\" = ?1 AND \"exported_evaluation\" = ?2
                   AND \"evaluation\" >= ?3 AND ?3 >= ?2",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(automation),
                    Param::Int(*expect),
                    Param::Int(*exported),
                ],
            )?;
            one(changed, || {
                format!(
                    "automation {automation} missing, not exported to {expect}, or {exported} \
                     outside it"
                )
            })
        }
    }
}
