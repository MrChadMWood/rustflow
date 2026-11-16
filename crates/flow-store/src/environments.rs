//! Immutable, passive environment records under the existing fenced writer.
use super::*;
use flow_model::environment::{self, Selection};

impl Store<'_> {
    pub fn register_environment(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        self.register_context_record(expected, intent, record, "environment")
    }

    /// Match caller-observed selection; no loaded-closure or execution authority.
    pub fn resolve_environment(
        &self,
        id: &str,
        interpreter_identity: &str,
        interpreter_digest: &str,
        abi: &str,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.load_environment_record(id).and_then(|record| {
            environment::match_selection(
                &record,
                &Selection {
                    interpreter_identity,
                    interpreter_digest,
                    abi,
                    profile_id: &self.profile.profile_id,
                },
                self.profile.limits,
            )?;
            record.into_owned(&self.connection)
        });
        operation.finish(&self.connection, result)
    }

    pub(super) fn validate_existing_environment(&self, id: &str) -> Result<(), Error> {
        let exists: bool = self
            .connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM records WHERE record_id=?1)",
                [id],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        if exists {
            self.load_environment_record(id)?;
        }
        Ok(())
    }

    fn load_environment_record(&self, id: &str) -> Result<read_operation::ReadValue, Error> {
        self._owner.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let cut = self
            .connection
            .query_row(
                "SELECT last_sequence FROM workspace_header WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        context_records::read(
            &self.connection,
            self.profile,
            &self.stamp,
            cut,
            id,
            context_records::Kind::Environment,
        )
        .map_err(|error| {
            if error.0 == "CONTEXT_NOT_AT_CUT" {
                Error("CORRUPT_STORE")
            } else {
                error
            }
        })
    }
}
