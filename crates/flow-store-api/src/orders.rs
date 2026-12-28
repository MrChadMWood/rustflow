//! Ordering's loads and writes, written once for both SQL
//! backends, as [`crate::automation`] is: streams, units, marks, which
//! units an invocation occupies, guard 9's decisions, the gate context and
//! the wake.
//!
//! Nothing here decides and no statement reads the clock. Lock 9
//! (`order_unit` rows ascending by `(stream, position)`, then
//! `order_stream`) is the order a caller applies its writes in; the loads
//! take no lock.

mod rows;

pub use rows::*;

use crate::partitions::{insert, one, rows, text};
use crate::read::{
    Cell, Cells, Dialect, Param, Session, Statement, check_result_row, columns,
    materialization_row, render, select,
};
use crate::rows::{InvocationState, MaterializationRow};
use crate::schema::Type;
use crate::{StoreError, StoreResult};

pub(crate) fn stream_row(row: Vec<Cell>) -> StoreResult<OrderStreamRow> {
    let mut c = Cells::new(row);
    Ok(OrderStreamRow {
        stream: c.text()?,
        start: c.opt_text()?,
        revision: c.int()?,
        created_at_ms: c.int()?,
        changed_at_ms: c.int()?,
    })
}

pub(crate) fn unit_row(row: Vec<Cell>) -> StoreResult<OrderUnitRow> {
    let mut c = Cells::new(row);
    let stream = c.text()?;
    let position = c.text()?;
    let label = c.text()?;
    let revision = c.int()?;
    let facts = c.text()?;
    Ok(OrderUnitRow {
        facts: parse_facts(&facts)
            .ok_or_else(|| StoreError::Corrupt(format!("order unit facts {facts:?}")))?,
        stream,
        position,
        label,
        revision,
        grouped: c.bool()?,
        commit: c.opt_text()?,
        run: c.opt_text()?,
        task: c.opt_text()?,
        accepted_at_ms: c.opt_int()?,
        changed_at_ms: c.int()?,
    })
}

pub(crate) fn mark_row(row: Vec<Cell>) -> StoreResult<OrderMarkRow> {
    let mut c = Cells::new(row);
    Ok(OrderMarkRow {
        stream: c.text()?,
        position: c.text()?,
        action: c.word(OrderMarkAction::parse)?,
        value: c.opt_text()?,
        actor: c.text()?,
        explanation: c.text()?,
        record_digest: c.text()?,
        at_ms: c.int()?,
    })
}

pub(crate) fn member_row(row: Vec<Cell>) -> StoreResult<OrderMemberRow> {
    let mut c = Cells::new(row);
    Ok(OrderMemberRow {
        run: c.text()?,
        task: c.text()?,
        stream: c.text()?,
        position: c.text()?,
    })
}

pub(crate) fn decision_row(row: Vec<Cell>) -> StoreResult<OrderDecisionRow> {
    let mut c = Cells::new(row);
    Ok(OrderDecisionRow {
        run: c.text()?,
        task: c.text()?,
        epoch: c.int()?,
        kind: c.word(OrderDecisionKind::parse)?,
        gates: c.text()?,
        cut_ms: c.int()?,
        decided_at_ms: c.int()?,
    })
}

fn qualified(table: &str, alias: &str) -> (String, Vec<Type>) {
    let (names, types) = columns(table);
    let names = names
        .split(", ")
        .map(|name| format!("{alias}.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    (names, types)
}

/// Split `row` into the cells of `widths`; a segment whose first cell is
/// NULL (a missing joined row) is `None`.
fn segments(mut row: Vec<Cell>, widths: &[usize]) -> StoreResult<Vec<Option<Vec<Cell>>>> {
    if row.len() != widths.iter().sum::<usize>() {
        return Err(StoreError::Corrupt("short gate row".into()));
    }
    let mut out = Vec::with_capacity(widths.len());
    for width in widths.iter().rev() {
        let segment = row.split_off(row.len() - width);
        out.push((segment.first() != Some(&Cell::Null)).then_some(segment));
    }
    out.reverse();
    Ok(out)
}

/// One stream leaf in one statement: the stream row, the unit asked about
/// and its occupancy per invocation state.
fn stream_standing(session: &mut dyn Session, leaf: &StreamLeaf) -> StoreResult<StreamStanding> {
    let (stream_columns, stream_types) = qualified("order_stream", "s");
    let (unit_columns, unit_types) = qualified("order_unit", "u");
    let (position, occupied, at) = match &leaf.unit {
        UnitLookup::At(at) => ("?2", "?2", at),
        UnitLookup::Before(at) => (
            "(SELECT max(b.\"position\") FROM @order_unit b
              WHERE b.\"stream\" = ?1 AND b.\"position\" < ?2)",
            "u.\"position\"",
            at,
        ),
    };
    let counts = InvocationState::ALL
        .iter()
        .map(|state| {
            format!(
                "(SELECT count(*) FROM @order_member o JOIN @invocation i
                    ON i.\"run\" = o.\"run\" AND i.\"task\" = o.\"task\"
                  WHERE o.\"stream\" = ?1 AND o.\"position\" = {occupied}
                    AND i.\"state\" = '{}')",
                state.as_str()
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT {stream_columns}, {unit_columns}, {counts}
         FROM (SELECT 1 AS \"one\") d
         LEFT JOIN @order_stream s ON s.\"stream\" = ?1
         LEFT JOIN @order_unit u ON u.\"stream\" = ?1 AND u.\"position\" = {position}"
    );
    let widths = [
        stream_types.len(),
        unit_types.len(),
        InvocationState::ALL.len(),
    ];
    let mut types = stream_types;
    types.extend(unit_types);
    types.extend(std::iter::repeat_n(Type::Int, InvocationState::ALL.len()));
    let query = Statement {
        sql: render(&session.dialect(), &sql),
        columns: types,
    };
    let row = session
        .query(&query, &[Param::Text(&leaf.stream), Param::Text(at)])?
        .pop()
        .ok_or_else(|| StoreError::Corrupt("gate row missing".into()))?;
    let mut parts = segments(row, &widths)?.into_iter();
    let stream = parts.next().flatten().map(stream_row).transpose()?;
    let unit = parts.next().flatten().map(unit_row).transpose()?;
    let mut counts = Cells::new(parts.next().flatten().unwrap_or_default());
    let mut occupancy = Vec::new();
    for state in InvocationState::ALL {
        let count = counts.opt_int()?.unwrap_or(0);
        if count > 0 {
            occupancy.push((*state, count));
        }
    }
    Ok(StreamStanding {
        stream,
        unit,
        occupancy,
    })
}

/// One asset leaf: the slice's newest record and an active overlapping
/// reservation in one statement, then that record's checks (immutable once
/// visible, written with it).
fn asset_standing(session: &mut dyn Session, leaf: &AssetLeaf) -> StoreResult<AssetStanding> {
    let (record_columns, record_types) = qualified("materialization", "m");
    let key = leaf.partition.as_deref().unwrap_or("");
    let sql = format!(
        "SELECT {record_columns},
            CAST(CASE WHEN EXISTS (SELECT 1 FROM @reservation r
                 WHERE r.\"kind\" = 'asset' AND r.\"name\" = ?1
                   AND r.\"state\" IN ('reserved', 'held')
                   AND (r.\"slice\" = '' OR r.\"slice\" = ?2 OR ?2 = ''))
                 THEN 1 ELSE 0 END AS BIGINT)
         FROM (SELECT 1 AS \"one\") d
         LEFT JOIN @materialization m ON m.\"asset\" = ?1 AND m.\"partition_key\" = ?2
           AND NOT EXISTS (SELECT 1 FROM @materialization n
                 WHERE n.\"asset\" = m.\"asset\" AND n.\"partition_key\" = m.\"partition_key\"
                   AND (n.\"accepted_at_ms\" > m.\"accepted_at_ms\"
                        OR (n.\"accepted_at_ms\" = m.\"accepted_at_ms\"
                            AND n.\"commit_id\" > m.\"commit_id\")))"
    );
    let widths = [record_types.len(), 1];
    let mut types = record_types;
    types.push(Type::Int);
    let query = Statement {
        sql: render(&session.dialect(), &sql),
        columns: types,
    };
    let row = session
        .query(&query, &[Param::Text(&leaf.asset), Param::Text(key)])?
        .pop()
        .ok_or_else(|| StoreError::Corrupt("gate row missing".into()))?;
    let mut parts = segments(row, &widths)?.into_iter();
    let materialization: Option<MaterializationRow> = parts
        .next()
        .flatten()
        .map(materialization_row)
        .transpose()?;
    let reserved = Cells::new(parts.next().flatten().unwrap_or_default()).int()? != 0;
    let checks = match &materialization {
        Some(record) => {
            let query = select(
                &session.dialect(),
                "check_result",
                "WHERE \"commit_id\" = ?1 AND \"asset\" = ?2 AND \"partition_key\" = ?3
                 ORDER BY \"check_name\"",
            );
            rows(
                session,
                &query,
                &[
                    Param::Text(&record.commit),
                    Param::Text(&leaf.asset),
                    Param::Text(key),
                ],
                check_result_row,
            )?
        }
        None => Vec::new(),
    };
    Ok(AssetStanding {
        materialization,
        checks,
        reserved,
    })
}

/// `Tx::load_gate`.
pub fn gate(session: &mut dyn Session, query: &GateQuery) -> StoreResult<GateContext> {
    let mut out = GateContext::default();
    for leaf in &query.streams {
        out.streams.push(stream_standing(session, leaf)?);
    }
    for leaf in &query.assets {
        out.assets.push(asset_standing(session, leaf)?);
    }
    Ok(out)
}

/// `Tx::load_order_stream`.
pub fn stream(session: &mut dyn Session, stream: &str) -> StoreResult<Option<OrderStreamRow>> {
    let query = select(&session.dialect(), "order_stream", "WHERE \"stream\" = ?1");
    Ok(rows(session, &query, &[Param::Text(stream)], stream_row)?.pop())
}

/// `Tx::load_order_streams`.
pub fn streams(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<OrderStreamRow>> {
    let query = select(
        &session.dialect(),
        "order_stream",
        "WHERE \"stream\" > ?1 ORDER BY \"stream\" LIMIT ?2",
    );
    let params = [
        Param::Text(after.unwrap_or("")),
        Param::Int(i64::from(limit)),
    ];
    rows(session, &query, &params, stream_row)
}

/// `Tx::load_order_stream_names`.
pub fn stream_names(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<String>> {
    let sql = render(
        &session.dialect(),
        "SELECT x.\"stream\" FROM (
            SELECT \"stream\" FROM @order_unit WHERE \"stream\" > ?1
            UNION SELECT \"stream\" FROM @order_mark WHERE \"stream\" > ?1
         ) x ORDER BY x.\"stream\" LIMIT ?2",
    );
    let query = Statement {
        sql,
        columns: vec![Type::Text],
    };
    let params = [
        Param::Text(after.unwrap_or("")),
        Param::Int(i64::from(limit)),
    ];
    rows(session, &query, &params, |row| Cells::new(row).text())
}

/// `Tx::load_order_units`.
pub fn units(
    session: &mut dyn Session,
    stream: &str,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<OrderUnitRow>> {
    let query = select(
        &session.dialect(),
        "order_unit",
        "WHERE \"stream\" = ?1 AND \"position\" > ?2 ORDER BY \"position\" LIMIT ?3",
    );
    let params = [
        Param::Text(stream),
        Param::Text(after.unwrap_or("")),
        Param::Int(i64::from(limit)),
    ];
    rows(session, &query, &params, unit_row)
}

/// `Tx::load_order_latest`.
pub fn latest(session: &mut dyn Session, stream: &str) -> StoreResult<Option<OrderUnitRow>> {
    let query = select(
        &session.dialect(),
        "order_unit",
        "WHERE \"stream\" = ?1 AND \"facts\" <> '[]' ORDER BY \"position\" DESC LIMIT 1",
    );
    Ok(rows(session, &query, &[Param::Text(stream)], unit_row)?.pop())
}

/// `Tx::load_order_occupants`.
pub fn occupants(
    session: &mut dyn Session,
    stream: &str,
    after: Option<(&str, &str, &str)>,
    limit: u32,
) -> StoreResult<Vec<OrderOccupant>> {
    let terminal = InvocationState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(|state| format!("'{}'", state.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = render(
        &session.dialect(),
        &format!(
            "SELECT o.\"run\", o.\"task\", o.\"stream\", o.\"position\", i.\"state\",
                i.\"epoch\", i.\"not_before_ms\", i.\"gate\"
             FROM @order_member o JOIN @invocation i
               ON i.\"run\" = o.\"run\" AND i.\"task\" = o.\"task\"
             WHERE o.\"stream\" = ?1 AND i.\"state\" NOT IN ({terminal})
               AND (o.\"position\" > ?2 OR (o.\"position\" = ?2
                    AND (o.\"run\" > ?3 OR (o.\"run\" = ?3 AND o.\"task\" > ?4))))
             ORDER BY o.\"position\", o.\"run\", o.\"task\" LIMIT ?5"
        ),
    );
    let query = Statement {
        sql,
        columns: vec![
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Int,
            Type::Int,
            Type::Text,
        ],
    };
    let (position, run, task) = after.unwrap_or(("", "", ""));
    // With no `after`, every position (all non-empty) is after `""`.
    let params = [
        Param::Text(stream),
        Param::Text(position),
        Param::Text(run),
        Param::Text(task),
        Param::Int(i64::from(limit)),
    ];
    rows(session, &query, &params, |row| {
        let mut c = Cells::new(row);
        Ok(OrderOccupant {
            member: OrderMemberRow {
                run: c.text()?,
                task: c.text()?,
                stream: c.text()?,
                position: c.text()?,
            },
            state: c.word(InvocationState::parse)?,
            epoch: c.int()?,
            not_before_ms: c.int()?,
            gate: c.text()?,
        })
    })
}

/// `Tx::lock_order_unit`.
pub fn unit_locked(
    session: &mut dyn Session,
    stream: &str,
    position: &str,
) -> StoreResult<Option<OrderUnitRow>> {
    let lock = crate::partitions::suffix(session, true);
    let query = select(
        &session.dialect(),
        "order_unit",
        &format!("WHERE \"stream\" = ?1 AND \"position\" = ?2{lock}"),
    );
    Ok(rows(
        session,
        &query,
        &[Param::Text(stream), Param::Text(position)],
        unit_row,
    )?
    .pop())
}

/// `Tx::load_order_marks`.
pub fn marks(session: &mut dyn Session, stream: &str) -> StoreResult<Vec<OrderMarkRow>> {
    let query = select(
        &session.dialect(),
        "order_mark",
        "WHERE \"stream\" = ?1
         ORDER BY \"at_ms\", \"position\", \"action\", \"record_digest\"",
    );
    rows(session, &query, &[Param::Text(stream)], mark_row)
}

fn of_run(task: Option<&str>) -> &'static str {
    match task {
        Some(_) => "WHERE \"run\" = ?1 AND \"task\" = ?2",
        None => "WHERE \"run\" = ?1",
    }
}

fn run_params<'a>(run: &'a str, task: Option<&'a str>) -> Vec<Param<'a>> {
    let mut params = vec![Param::Text(run)];
    params.extend(task.map(Param::Text));
    params
}

/// `Tx::load_order_members`.
pub fn members(
    session: &mut dyn Session,
    run: &str,
    task: Option<&str>,
) -> StoreResult<Vec<OrderMemberRow>> {
    let tail = format!(
        "{} ORDER BY \"task\", \"stream\", \"position\"",
        of_run(task)
    );
    let query = select(&session.dialect(), "order_member", &tail);
    rows(session, &query, &run_params(run, task), member_row)
}

/// `Tx::load_order_decisions`.
pub fn decisions(
    session: &mut dyn Session,
    run: &str,
    task: Option<&str>,
) -> StoreResult<Vec<OrderDecisionRow>> {
    let tail = format!("{} ORDER BY \"task\", \"epoch\", \"kind\"", of_run(task));
    let query = select(&session.dialect(), "order_decision", &tail);
    rows(session, &query, &run_params(run, task), decision_row)
}

/// The checks of `order_unit` (the memory store applies them as the schema
/// does). An insert-if-absent carries no facts and no evidence.
pub fn check_unit(row: &OrderUnitRow, inserting: bool) -> Result<(), &'static str> {
    let evidence = [
        row.commit.is_some(),
        row.run.is_some(),
        row.task.is_some(),
        row.accepted_at_ms.is_some(),
    ];
    if row.position.is_empty()
        || row.revision < 0
        || evidence.iter().any(|present| *present != evidence[0])
    {
        return Err("order unit");
    }
    let mut sorted = row.facts.clone();
    sorted.sort_by_key(|fact| fact.as_str());
    sorted.dedup();
    if sorted != row.facts {
        return Err("order unit facts are not sorted and distinct");
    }
    if inserting && (!row.facts.is_empty() || evidence[0] || row.grouped) {
        return Err("order unit inserted with facts");
    }
    Ok(())
}

/// The checks of `order_mark`.
pub fn check_mark(row: &OrderMarkRow) -> Result<(), &'static str> {
    let start = row.action == OrderMarkAction::Start;
    if start != row.position.is_empty() || start != row.value.is_some() {
        return Err("order mark");
    }
    Ok(())
}

/// The checks of `order_decision`.
pub fn check_decision(row: &OrderDecisionRow) -> Result<(), &'static str> {
    if row.epoch < 0 || row.gates.len() < 2 || row.gates.len() > MAX_GATE_DECISION {
        return Err("order decision");
    }
    Ok(())
}

/// Apply one ordering write in the open transaction.
pub fn apply(session: &mut dyn Session, mutation: &OrderMutation) -> StoreResult<()> {
    let conflict = |what: &str| StoreError::Conflict(what.to_owned());
    match mutation {
        OrderMutation::PutOrderStream {
            expect_revision,
            row,
        } => {
            let Some(expect) = expect_revision else {
                insert(
                    session,
                    "order_stream",
                    &[
                        Param::Text(&row.stream),
                        text(&row.start),
                        Param::Int(row.revision),
                        Param::Int(row.created_at_ms),
                        Param::Int(row.changed_at_ms),
                    ],
                    true,
                )?;
                return Ok(());
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @order_stream SET \"start\" = ?2, \"revision\" = ?3,
                    \"changed_at_ms\" = ?4
                 WHERE \"stream\" = ?1 AND \"revision\" = ?5",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(&row.stream),
                    text(&row.start),
                    Param::Int(row.revision),
                    Param::Int(row.changed_at_ms),
                    Param::Int(*expect),
                ],
            )?;
            one(changed, || {
                format!(
                    "order stream {} missing or not at revision {expect}",
                    row.stream
                )
            })
        }
        OrderMutation::PutOrderUnit {
            expect_revision,
            row,
        } => {
            check_unit(row, expect_revision.is_none()).map_err(conflict)?;
            let facts = facts_text(&row.facts);
            let Some(expect) = expect_revision else {
                insert(
                    session,
                    "order_unit",
                    &[
                        Param::Text(&row.stream),
                        Param::Text(&row.position),
                        Param::Text(&row.label),
                        Param::Int(row.revision),
                        Param::Text(&facts),
                        Param::Bool(row.grouped),
                        text(&row.commit),
                        text(&row.run),
                        text(&row.task),
                        crate::partitions::int(row.accepted_at_ms),
                        Param::Int(row.changed_at_ms),
                    ],
                    true,
                )?;
                return Ok(());
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @order_unit SET \"revision\" = ?3, \"facts\" = ?4, \"grouped\" = ?5,
                    \"commit_id\" = ?6, \"run\" = ?7, \"task\" = ?8, \"accepted_at_ms\" = ?9,
                    \"changed_at_ms\" = ?10
                 WHERE \"stream\" = ?1 AND \"position\" = ?2 AND \"revision\" = ?11
                   AND \"label\" = ?12",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(&row.stream),
                    Param::Text(&row.position),
                    Param::Int(row.revision),
                    Param::Text(&facts),
                    Param::Bool(row.grouped),
                    text(&row.commit),
                    text(&row.run),
                    text(&row.task),
                    crate::partitions::int(row.accepted_at_ms),
                    Param::Int(row.changed_at_ms),
                    Param::Int(*expect),
                    Param::Text(&row.label),
                ],
            )?;
            one(changed, || {
                format!(
                    "order unit {}/{} missing, relabelled or not at revision {expect}",
                    row.stream, row.position
                )
            })
        }
        OrderMutation::InsertOrderMember(row) => insert(
            session,
            "order_member",
            &[
                Param::Text(&row.run),
                Param::Text(&row.task),
                Param::Text(&row.stream),
                Param::Text(&row.position),
            ],
            false,
        )
        .map(drop),
        OrderMutation::InsertOrderDecision(row) => {
            check_decision(row).map_err(conflict)?;
            insert(
                session,
                "order_decision",
                &[
                    Param::Text(&row.run),
                    Param::Text(&row.task),
                    Param::Int(row.epoch),
                    Param::Text(row.kind.as_str()),
                    Param::Text(&row.gates),
                    Param::Int(row.cut_ms),
                    Param::Int(row.decided_at_ms),
                ],
                false,
            )
            .map(drop)
        }
        OrderMutation::InsertOrderMark(row) => insert(
            session,
            "order_mark",
            &[
                Param::Text(&row.stream),
                Param::Text(&row.position),
                Param::Text(row.action.as_str()),
                text(&row.value),
                Param::Text(&row.actor),
                Param::Text(&row.explanation),
                Param::Text(&row.record_digest),
                Param::Int(row.at_ms),
            ],
            false,
        )
        .map(drop),
        OrderMutation::WakeGated {
            stream,
            after,
            limit,
            now_ms,
        } => {
            let lock = match session.dialect() {
                Dialect::Postgres(_) => " FOR UPDATE OF i SKIP LOCKED",
                Dialect::Sqlite => "",
            };
            let sql = render(
                &session.dialect(),
                &format!(
                    "UPDATE @invocation SET \"not_before_ms\" = ?4
                     WHERE (\"run\", \"task\") IN (
                        SELECT i.\"run\", i.\"task\" FROM @order_member o
                        JOIN @invocation i ON i.\"run\" = o.\"run\" AND i.\"task\" = o.\"task\"
                        WHERE o.\"stream\" = ?1 AND o.\"position\" > ?2
                          AND i.\"state\" = 'ready' AND i.\"not_before_ms\" > ?4
                        ORDER BY o.\"position\", o.\"run\", o.\"task\" LIMIT ?3{lock})"
                ),
            );
            session.execute(
                &sql,
                &[
                    Param::Text(stream),
                    Param::Text(after),
                    Param::Int(i64::from(*limit)),
                    Param::Int(*now_ms),
                ],
            )?;
            Ok(())
        }
    }
}

/// `FlowUsage::gate_waiting` of `Tx::load_flow_usage`: `ready`
/// invocations of the flow's runs that carry a gate.
pub fn gate_waiting(session: &mut dyn Session, flow: &str) -> StoreResult<i64> {
    let sql = render(
        &session.dialect(),
        "SELECT count(*) FROM @invocation i JOIN @run r ON r.\"run\" = i.\"run\"
         WHERE r.\"flow\" = ?1 AND i.\"state\" = 'ready' AND i.\"gate\" <> '{}'",
    );
    let query = Statement {
        sql,
        columns: vec![Type::Int],
    };
    let row = session
        .query(&query, &[Param::Text(flow)])?
        .pop()
        .unwrap_or_default();
    Ok(Cells::new(row).opt_int()?.unwrap_or(0))
}
