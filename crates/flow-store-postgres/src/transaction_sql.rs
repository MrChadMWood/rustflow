//! Statements shared by native transaction decisions, not a transaction lifecycle.

use super::*;

/// Implement only for an adapter scoped to one open database transaction.
pub trait TransactionSql {
    #[cfg(all(unix, feature = "unix-control-test"))]
    fn batch_execute(&mut self, sql: &str) -> Result<(), Error>;
    fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error>;
    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error>;
    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error>;
    fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error>;
}

impl TransactionSql for Transaction<'_> {
    #[cfg(all(unix, feature = "unix-control-test"))]
    fn batch_execute(&mut self, sql: &str) -> Result<(), Error> {
        Ok(Transaction::batch_execute(self, sql)?)
    }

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

    fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error> {
        Ok(Transaction::execute(self, sql, params)?)
    }
}
