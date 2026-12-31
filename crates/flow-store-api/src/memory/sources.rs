//! The memory store's sources: the same contract as `crate::sources`
//! implements in SQL, with the schema's checks and keys applied directly.

use super::conflict;
use crate::StoreResult;
use crate::sources::*;
use std::collections::BTreeMap;

/// The source tables of the memory store.
#[derive(Clone, Default)]
pub(super) struct Sources {
    pub(super) rows: BTreeMap<String, SourceRow>,
    /// `(source, revision)`.
    polls: BTreeMap<(String, i64), SourcePollRow>,
}

fn checked(result: Result<(), &'static str>) -> StoreResult<()> {
    result.or_else(|what| conflict(format!("{what}: check rejected")))
}

impl Sources {
    pub(super) fn page(&self, after: Option<&str>, limit: u32) -> Vec<SourceRow> {
        let after = after.unwrap_or("");
        self.rows
            .values()
            .filter(|row| row.name.as_str() > after)
            .take(limit as usize)
            .cloned()
            .collect()
    }

    pub(super) fn polls_of(
        &self,
        source: &str,
        before: Option<i64>,
        limit: u32,
    ) -> Vec<SourcePollRow> {
        let before = before.unwrap_or(i64::MAX);
        self.polls
            .range((source.to_owned(), i64::MIN)..(source.to_owned(), before))
            .rev()
            .take(limit as usize)
            .map(|(_, row)| row.clone())
            .collect()
    }

    pub(super) fn by_commit(&self, commit: &str) -> Option<SourcePollRow> {
        self.polls
            .values()
            .find(|row| row.commit.as_deref() == Some(commit))
            .cloned()
    }

    pub(super) fn apply(&mut self, mutation: CaptureMutation) -> StoreResult<()> {
        match mutation {
            CaptureMutation::PutSource {
                expect_revision,
                row,
            } => {
                checked(check_source(&row))?;
                match (expect_revision, self.rows.get_mut(&row.name)) {
                    (None, None) => {
                        self.rows.insert(row.name.clone(), row);
                    }
                    (Some(expect), Some(stored)) if stored.revision == expect => {
                        *stored = SourceRow {
                            created_at_ms: stored.created_at_ms,
                            ..row
                        };
                    }
                    (_, _) => {
                        return conflict(format!(
                            "source {} missing, present or not at the expected revision",
                            row.name
                        ));
                    }
                }
                Ok(())
            }
            CaptureMutation::InsertPoll(row) => {
                checked(check_poll(&row))?;
                let key = (row.source.clone(), row.revision);
                if self.polls.contains_key(&key) {
                    return conflict(format!(
                        "source_poll {}/{} exists",
                        row.source, row.revision
                    ));
                }
                self.polls.insert(key, row);
                Ok(())
            }
        }
    }
}
