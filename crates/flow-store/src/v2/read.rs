//! SQLite [`Session`] of the shared v2 reader (`flow_store_api::read`).
//!
//! The reader's statements are written once over the schema description;
//! this file only binds parameters and returns cells by declared type.

use super::{SqliteStore, db, host_now_ms};
use flow_store_api::read::{Cell, Dialect, Param, Session, Sessions, Statement};
use flow_store_api::schema::Type;
use flow_store_api::{Intent, StoreError, StoreResult};
use rusqlite::types::{Value, ValueRef};
use rusqlite::{Connection, TransactionBehavior, params_from_iter};

pub(super) struct SqliteSession<'c> {
    pub(super) conn: &'c Connection,
}

fn value(param: &Param<'_>) -> Value {
    match *param {
        Param::Text(text) => Value::Text(text.to_owned()),
        Param::Int(value) => Value::Integer(value),
        Param::Bool(value) => Value::Integer(i64::from(value)),
        Param::Bytes(bytes) => Value::Blob(bytes.to_vec()),
        Param::Null => Value::Null,
    }
}

fn cell(raw: ValueRef<'_>, ty: Type) -> StoreResult<Cell> {
    Ok(match (raw, ty) {
        (ValueRef::Null, _) => Cell::Null,
        (ValueRef::Integer(value), Type::Bool) => Cell::Bool(value != 0),
        (ValueRef::Integer(value), Type::Int | Type::Serial) => Cell::Int(value),
        (ValueRef::Text(text), Type::Text) => Cell::Text(
            std::str::from_utf8(text)
                .map_err(|_| StoreError::Corrupt("stored text is not UTF-8".into()))?
                .to_owned(),
        ),
        (ValueRef::Blob(bytes), Type::Bytes) => Cell::Bytes(bytes.to_vec()),
        _ => {
            return Err(StoreError::Corrupt(format!(
                "stored value does not have its declared type {ty:?}"
            )));
        }
    })
}

impl Session for SqliteSession<'_> {
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }

    fn now_ms(&mut self) -> StoreResult<i64> {
        Ok(host_now_ms())
    }

    fn query(
        &mut self,
        statement: &Statement,
        params: &[Param<'_>],
    ) -> StoreResult<Vec<Vec<Cell>>> {
        let mut query = self.conn.prepare(&statement.sql).map_err(db)?;
        let mut rows = query
            .query(params_from_iter(params.iter().map(value)))
            .map_err(db)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(db)? {
            let mut cells = Vec::with_capacity(statement.columns.len());
            for (at, ty) in statement.columns.iter().enumerate() {
                cells.push(cell(row.get_ref(at).map_err(db)?, *ty)?);
            }
            out.push(cells);
        }
        Ok(out)
    }

    fn execute(&mut self, sql: &str, params: &[Param<'_>]) -> StoreResult<u64> {
        let changed = self
            .conn
            .prepare(sql)
            .and_then(|mut statement| statement.execute(params_from_iter(params.iter().map(value))))
            .map_err(db)?;
        Ok(changed as u64)
    }

    fn exclusive(&mut self, _key: &str) -> StoreResult<()> {
        // `BEGIN IMMEDIATE` already holds the single writer lock.
        Ok(())
    }
}

/// A deferred read snapshot for [`Intent::Read`], `BEGIN IMMEDIATE` for
/// [`Intent::Write`]. Commits only when `body` succeeds.
impl Sessions for SqliteStore {
    fn run_session(
        &mut self,
        intent: Intent,
        body: &mut dyn FnMut(&mut dyn Session) -> StoreResult<()>,
    ) -> StoreResult<()> {
        let behavior = match intent {
            Intent::Read => TransactionBehavior::Deferred,
            Intent::Write => TransactionBehavior::Immediate,
        };
        let tx = self.conn.transaction_with_behavior(behavior).map_err(db)?;
        body(&mut SqliteSession { conn: &tx })?;
        tx.commit().map_err(db)
    }
}
