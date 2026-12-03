//! Statements shared by native transaction decisions, not a transaction lifecycle.

use super::*;
use postgres::{Statement, ToStatement};

/// Implement only for an adapter scoped to one open database transaction.
pub(super) trait TransactionSql {
    fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error>;
    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error>;
    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error>;
    fn prepare(&mut self, sql: &str) -> Result<Statement, Error>;
    fn execute(
        &mut self,
        sql: &(impl ToStatement + ?Sized),
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, Error>;
    fn batch_execute(&mut self, sql: &str) -> Result<(), Error>;

    /// Keep the nested writes on `true`, roll them back on `false`. Both
    /// outcomes require acknowledgment. On error the outer decision must abort.
    /// `name` is a trusted SQL identifier, not request data.
    fn with_savepoint(
        &mut self,
        name: &'static str,
        decide: impl FnOnce(&mut Self) -> Result<bool, Error>,
    ) -> Result<bool, Error>
    where
        Self: Sized,
    {
        self.batch_execute(&format!("SAVEPOINT {name}"))?;
        if decide(self)? {
            self.batch_execute(&format!("RELEASE {name}"))?;
            Ok(true)
        } else {
            self.batch_execute(&format!("ROLLBACK TO {name}"))?;
            Ok(false)
        }
    }
}

impl TransactionSql for Transaction<'_> {
    fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error> {
        Ok(Transaction::query(self, sql, params)?)
    }

    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error> {
        Ok(Transaction::query_opt(self, sql, params)?)
    }

    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error> {
        Ok(Transaction::query_one(self, sql, params)?)
    }

    fn prepare(&mut self, sql: &str) -> Result<Statement, Error> {
        Ok(Transaction::prepare(self, sql)?)
    }

    fn execute(
        &mut self,
        sql: &(impl ToStatement + ?Sized),
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, Error> {
        Ok(Transaction::execute(self, sql, params)?)
    }

    fn batch_execute(&mut self, sql: &str) -> Result<(), Error> {
        Ok(Transaction::batch_execute(self, sql)?)
    }
}
