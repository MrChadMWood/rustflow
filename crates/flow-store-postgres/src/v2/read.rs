//! PostgreSQL [`Session`] of the shared v2 reader (`flow_store_api::read`).
//!
//! The reader's statements are written once over the schema description;
//! this file only binds parameters and returns cells by declared type. A
//! read session is REPEATABLE READ READ ONLY (one snapshot, no locks); a
//! write session is READ COMMITTED, as the engine's commands.

use super::{PostgresStore, db};
use flow_store_api::read::{Cell, Dialect, Param, Session, Sessions, Statement};
use flow_store_api::schema::Type;
use flow_store_api::{Intent, StoreError, StoreResult};
use postgres::types::ToSql;
use postgres::{IsolationLevel, Transaction};

struct PostgresSession<'t, 'c> {
    tx: &'t mut Transaction<'c>,
    schema: &'t str,
}

/// Owned parameter values, borrowed as `ToSql` for one statement.
enum Bound {
    Text(String),
    Int(i64),
    Bool(bool),
    Null(Option<String>),
}

impl Bound {
    fn new(param: &Param<'_>) -> Self {
        match *param {
            Param::Text(text) => Self::Text(text.to_owned()),
            Param::Int(value) => Self::Int(value),
            Param::Bool(value) => Self::Bool(value),
            Param::Null => Self::Null(None),
        }
    }

    fn sql(&self) -> &(dyn ToSql + Sync) {
        match self {
            Self::Text(text) => text,
            Self::Int(value) => value,
            Self::Bool(value) => value,
            Self::Null(value) => value,
        }
    }
}

fn bind(params: &[Param<'_>]) -> Vec<Bound> {
    params.iter().map(Bound::new).collect()
}

impl Session for PostgresSession<'_, '_> {
    fn dialect(&self) -> Dialect {
        Dialect::Postgres(self.schema.to_owned())
    }

    fn now_ms(&mut self) -> StoreResult<i64> {
        Ok(self
            .tx
            .query_one(
                "SELECT floor(extract(epoch FROM now()) * 1000)::bigint",
                &[],
            )
            .map_err(db)?
            .get(0))
    }

    fn query(
        &mut self,
        statement: &Statement,
        params: &[Param<'_>],
    ) -> StoreResult<Vec<Vec<Cell>>> {
        let bound = bind(params);
        let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(Bound::sql).collect();
        let rows = self.tx.query(&statement.sql, &refs).map_err(db)?;
        let corrupt = |error: postgres::Error| StoreError::Corrupt(error.to_string());
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let mut cells = Vec::with_capacity(statement.columns.len());
            for (at, ty) in statement.columns.iter().enumerate() {
                let cell = match ty {
                    Type::Text => row
                        .try_get::<_, Option<String>>(at)
                        .map_err(corrupt)?
                        .map(Cell::Text),
                    Type::Int | Type::Serial => row
                        .try_get::<_, Option<i64>>(at)
                        .map_err(corrupt)?
                        .map(Cell::Int),
                    Type::Bool => row
                        .try_get::<_, Option<bool>>(at)
                        .map_err(corrupt)?
                        .map(Cell::Bool),
                    Type::Bytes => row
                        .try_get::<_, Option<Vec<u8>>>(at)
                        .map_err(corrupt)?
                        .map(Cell::Bytes),
                };
                cells.push(cell.unwrap_or(Cell::Null));
            }
            out.push(cells);
        }
        Ok(out)
    }

    fn execute(&mut self, sql: &str, params: &[Param<'_>]) -> StoreResult<u64> {
        let bound = bind(params);
        let refs: Vec<&(dyn ToSql + Sync)> = bound.iter().map(Bound::sql).collect();
        self.tx.execute(sql, &refs).map_err(db)
    }

    fn exclusive(&mut self, key: &str) -> StoreResult<()> {
        // The two-key form is a keyspace apart from the run-key locks of
        // submission (`pg_advisory_xact_lock(bigint)`).
        self.tx
            .execute(
                "SELECT pg_advisory_xact_lock(hashtext('rustflow'), hashtext($1))",
                &[&key],
            )
            .map(|_| ())
            .map_err(db)
    }
}

/// One transaction of the shared reader on this connection. Commits only
/// when `body` succeeds; a failed COMMIT is reported as a backend error, so
/// a write session's caller resolves by reading again (every reader write is
/// idempotent by key).
impl Sessions for PostgresStore {
    fn run_session(
        &mut self,
        intent: Intent,
        body: &mut dyn FnMut(&mut dyn Session) -> StoreResult<()>,
    ) -> StoreResult<()> {
        let builder = self.client.build_transaction();
        let builder = match intent {
            Intent::Read => builder
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true),
            Intent::Write => builder.isolation_level(IsolationLevel::ReadCommitted),
        };
        let mut tx = builder.start().map_err(db)?;
        body(&mut PostgresSession {
            tx: &mut tx,
            schema: &self.schema,
        })?;
        tx.commit().map_err(db)
    }
}
