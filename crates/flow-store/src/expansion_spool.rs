//! Disposable disk-backed complete validation, NOT durable expansion sealing.
//! No catalogue, producer receipt, publication or native admission is changed.
use crate::sqlite;
use flow_model::{
    Error, expansion::KeyedRowContract, identity::BlobHasher, profile::OperationalProfile,
};
use rusqlite::{Connection, params};
use serde_json::Value;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

pub(crate) type SharedMeter = Arc<dyn Fn(usize) -> Result<(), Error> + Send + Sync>;

#[cfg(test)]
#[path = "foundation_spool_controls.rs"]
mod foundation_spool_controls;

#[cfg(test)]
thread_local! {
    static ROW_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn arm_row_hook(hook: impl FnOnce() + 'static) {
    ROW_HOOK.with(|slot| {
        assert!(slot.borrow().is_none());
        *slot.borrow_mut() = Some(Box::new(hook));
    });
}

struct Budget {
    left: AtomicUsize,
    deadline: Instant,
    transaction_control: AtomicBool,
    inherited: Option<SharedMeter>,
}
impl Budget {
    fn charge(&self, amount: usize) -> Result<(), Error> {
        if crate::deadline_clock::now() >= self.deadline {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if let Some(inherited) = &self.inherited {
            inherited(amount)?;
        }
        self.left
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(amount)
            })
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
}

pub struct KeyedRowsDraft {
    connection: Connection,
    contract: KeyedRowContract,
    budget: Arc<Budget>,
    rows: usize,
    bytes: usize,
    max_rows: usize,
    max_bytes: usize,
    max_map_bytes: usize,
    page_rows: usize,
    page_bytes: usize,
    poisoned: bool,
}

/// Validation digests only: no producer binding, immutable seal or launch permit.
pub struct KeyedRowsSummary {
    pub rows: usize,
    pub key_set_digest: String,
    pub order_digest: String,
    pub rows_digest: String,
}

pub struct ValidatedKeyedRows {
    draft: KeyedRowsDraft,
    summary: KeyedRowsSummary,
}

pub struct KeyedRow {
    ordinal: usize,
    key: Vec<u8>,
    value: Value,
}
impl KeyedRow {
    pub fn source_ordinal(&self) -> usize {
        self.ordinal
    }
    pub fn canonical_key(&self) -> &[u8] {
        &self.key
    }
    pub fn value(&self) -> &Value {
        &self.value
    }
}

impl KeyedRowsDraft {
    /// Native transport preparation only. The caller must authenticate producer
    /// provenance and compare the returned byte identity before using the rows.
    #[cfg(test)]
    pub(crate) fn read_json_lines(
        profile: &OperationalProfile,
        inputs: &[String],
        reader: impl std::io::Read,
        meter: SharedMeter,
    ) -> Result<(ValidatedKeyedRows, String, u64), Error> {
        Self::read_json_lines_validated(profile, inputs, reader, meter, &mut |_| Ok(()))
    }

    pub(crate) fn read_json_lines_validated(
        profile: &OperationalProfile,
        inputs: &[String],
        reader: impl std::io::Read,
        meter: SharedMeter,
        validate: &mut impl FnMut(&Value) -> Result<(), Error>,
    ) -> Result<(ValidatedKeyedRows, String, u64), Error> {
        use std::io::{BufRead, Read};
        let mut draft = Self::new_internal(profile, inputs, Some(meter))?;
        let mut reader = std::io::BufReader::with_capacity(profile.query_bytes.min(65536), reader);
        let mut hasher = BlobHasher::default();
        let mut total = 0usize;
        loop {
            draft.budget.charge(1)?;
            // Include LF in the transport cap. Take bounds allocation even when
            // the producer supplies no newline, before the JSON parser runs.
            let cap = profile.limits.bytes.min(profile.query_bytes);
            let mut line = Vec::new();
            let count = reader
                .by_ref()
                .take(u64::try_from(cap).map_err(|_| Error("RESOURCE_LIMIT"))? + 1)
                .read_until(b'\n', &mut line)
                .map_err(|_| Error("ARTIFACT_IO"))?;
            if count == 0 {
                break;
            }
            total = total.checked_add(count).ok_or(Error("RESOURCE_LIMIT"))?;
            if count > cap || total > profile.limit("staging_bytes")? {
                return Err(Error("RESOURCE_LIMIT"));
            }
            draft.budget.charge(count)?;
            hasher.update(&line)?;
            if line.pop() != Some(b'\n') || line.is_empty() {
                return Err(Error("INVALID_EXPANSION_STREAM"));
            }
            // Reuse the strict duplicate-field/number/depth parser, not serde's
            // permissive Value decoder or a second JSON implementation.
            let row = flow_model::json::parse(&line, profile.limits)?;
            validate(&row)?;
            draft.append_page(&[row])?;
        }
        let (digest, count) = hasher.finish();
        Ok((draft.finish()?, digest, count))
    }

    pub fn new(profile: &OperationalProfile, inputs: &[String]) -> Result<Self, Error> {
        Self::new_internal(profile, inputs, None)
    }

    fn new_internal(
        profile: &OperationalProfile,
        inputs: &[String],
        inherited: Option<SharedMeter>,
    ) -> Result<Self, Error> {
        let value_limits = flow_model::Limits {
            bytes: profile
                .limits
                .bytes
                .min(profile.limit("inline_value_bytes")?),
            ..profile.limits
        };
        let contract = KeyedRowContract::with_value_limits(
            inputs,
            profile.limit("map_key_bytes")?,
            profile.limits,
            value_limits,
        )?;
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(
                u64::try_from(profile.limit("invocation_deadline_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let budget = Arc::new(Budget {
            left: AtomicUsize::new(profile.limit("parser_work")?),
            deadline,
            transaction_control: AtomicBool::new(false),
            inherited,
        });
        let connection = sqlite::expansion_scratch(profile)?;
        let progress = Arc::clone(&budget);
        connection
            .progress_handler(
                1,
                Some(move || {
                    !progress.transaction_control.load(Ordering::Relaxed)
                        && progress.charge(1).is_err()
                }),
            )
            .map_err(sqlite::error)?;
        connection.execute_batch("CREATE TEMP TABLE keyed_rows(ordinal INTEGER PRIMARY KEY, key BLOB NOT NULL UNIQUE, row BLOB NOT NULL) STRICT;").map_err(|e| db_error(e, &budget))?;
        Ok(Self {
            connection,
            contract,
            budget,
            rows: 0,
            bytes: 0,
            max_rows: profile.limit("map_keys")?,
            max_bytes: profile.limit("staging_bytes")?,
            max_map_bytes: profile.limit("map_total_bytes")?,
            page_rows: profile.query_rows,
            page_bytes: profile.query_bytes,
            poisoned: false,
        })
    }

    pub fn accepted_rows(&self) -> usize {
        self.rows
    }

    pub fn append_page(&mut self, page: &[Value]) -> Result<(), Error> {
        if self.poisoned {
            return Err(Error("INVALID_EXPANSION_DRAFT"));
        }
        // Latch before any fallible operation. Even a caller-correctable error
        // must not accidentally turn an incomplete discovery into a valid prefix.
        self.poisoned = true;
        if page.is_empty() || page.len() > self.page_rows {
            return Err(Error("INVALID_EXPANSION_PAGE"));
        }
        let count = self
            .rows
            .checked_add(page.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if count > self.max_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.budget.charge(page.len())?;
        // Reserve BEGIN and possible rollback before touching transaction state.
        // Cleanup must remain possible even after the work budget is exhausted.
        self.budget.charge(2)?;
        self.budget
            .transaction_control
            .store(true, Ordering::Relaxed);
        let started = self.connection.transaction();
        self.budget
            .transaction_control
            .store(false, Ordering::Relaxed);
        let tx = started.map_err(sqlite::error)?;
        let prepared_page = (|| {
            let mut added = 0usize;
            for (offset, candidate) in page.iter().enumerate() {
                #[cfg(test)]
                ROW_HOOK.with(|slot| {
                    let hook = slot.borrow_mut().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                });
                let prepared = self
                    .contract
                    .prepare(candidate, &mut |n| self.budget.charge(n))?;
                let size = prepared
                    .canonical_key()
                    .len()
                    .checked_add(prepared.canonical_row().len())
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                added = added.checked_add(size).ok_or(Error("RESOURCE_LIMIT"))?;
                if self
                    .bytes
                    .checked_add(added)
                    .is_none_or(|n| n > self.max_map_bytes)
                {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                if added > self.page_bytes
                    || self
                        .bytes
                        .checked_add(added)
                        .is_none_or(|n| n > self.max_bytes)
                {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                let ordinal =
                    i64::try_from(self.rows + offset).map_err(|_| Error("RESOURCE_LIMIT"))?;
                tx.execute(
                    "INSERT INTO keyed_rows(ordinal,key,row) VALUES(?1,?2,?3)",
                    params![ordinal, prepared.canonical_key(), prepared.canonical_row()],
                )
                .map_err(|e| {
                    if e.sqlite_error()
                        .is_some_and(|e| e.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE)
                    {
                        Error("DUPLICATE_EXPANSION_KEY")
                    } else {
                        db_error(e, &self.budget)
                    }
                })?;
            }
            // SQLite may invoke its progress hook AFTER COMMIT has taken effect.
            // Reserve this finite scratch-only commit as one operation beforehand;
            // never report a budget refusal after the page has become committed.
            // This is not a bound on wall time or filesystem I/O during commit.
            self.budget.charge(1)?;
            Ok(added)
        })();
        let added = match prepared_page {
            Ok(added) => added,
            Err(error) => {
                self.budget
                    .transaction_control
                    .store(true, Ordering::Relaxed);
                // A VM interrupt may already have rolled back the transaction.
                let rollback = if tx.is_autocommit() {
                    drop(tx);
                    Ok(())
                } else {
                    tx.rollback()
                };
                self.budget
                    .transaction_control
                    .store(false, Ordering::Relaxed);
                rollback.map_err(sqlite::error)?;
                return Err(error);
            }
        };
        self.budget
            .transaction_control
            .store(true, Ordering::Relaxed);
        let committed = tx.commit();
        self.budget
            .transaction_control
            .store(false, Ordering::Relaxed);
        committed.map_err(|e| db_error(e, &self.budget))?;
        self.rows = count;
        self.bytes += added;
        self.poisoned = false;
        Ok(())
    }

    /// Consumes the draft. Only the completely validated index can be paged.
    pub fn finish(self) -> Result<ValidatedKeyedRows, Error> {
        if self.poisoned {
            return Err(Error("INVALID_EXPANSION_DRAFT"));
        }
        let key_set_digest = self.digest(
            "SELECT key FROM keyed_rows ORDER BY key",
            b"rustflow-expansion-key-set-v1\0",
        )?;
        let order_digest = self.digest(
            "SELECT key FROM keyed_rows ORDER BY ordinal",
            b"rustflow-expansion-order-v1\0",
        )?;
        let rows_digest = self.digest(
            "SELECT row FROM keyed_rows ORDER BY ordinal",
            b"rustflow-expansion-rows-v1\0",
        )?;
        let summary = KeyedRowsSummary {
            rows: self.rows,
            key_set_digest,
            order_digest,
            rows_digest,
        };
        Ok(ValidatedKeyedRows {
            draft: self,
            summary,
        })
    }

    fn digest(&self, sql: &str, domain: &[u8]) -> Result<String, Error> {
        self.budget.charge(1)?;
        let mut hasher = BlobHasher::default();
        hasher.update(domain)?;
        hasher.update(
            &u64::try_from(self.rows)
                .map_err(|_| Error("RESOURCE_LIMIT"))?
                .to_be_bytes(),
        )?;
        let mut statement = self.connection.prepare(sql).map_err(sqlite::error)?;
        let mut query = statement.query([]).map_err(|e| db_error(e, &self.budget))?;
        while let Some(row) = query.next().map_err(|e| db_error(e, &self.budget))? {
            let bytes = row
                .get_ref(0)
                .map_err(sqlite::error)?
                .as_blob()
                .map_err(|_| Error("STORAGE_IO"))?;
            self.budget
                .charge(bytes.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            hasher.update(
                &u64::try_from(bytes.len())
                    .map_err(|_| Error("RESOURCE_LIMIT"))?
                    .to_be_bytes(),
            )?;
            hasher.update(bytes)?;
        }
        Ok(hasher.finish().0)
    }
}

impl ValidatedKeyedRows {
    pub fn summary(&self) -> &KeyedRowsSummary {
        &self.summary
    }

    /// Complete admitted row-content bytes: canonical key plus canonical row for
    /// each occurrence. This is not the JSONL transport or SQLite storage size.
    /// Only a successfully finished, unpoisoned draft can expose this total;
    /// caller-constructed summaries cannot supply it or grant native authority.
    pub fn canonical_row_bytes(&self) -> usize {
        self.draft.bytes
    }

    pub fn page(&self, start: usize, limit: usize) -> Result<Vec<KeyedRow>, Error> {
        let draft = &self.draft;
        if limit == 0 || limit > draft.page_rows {
            return Err(Error("INVALID_EXPANSION_PAGE"));
        }
        if start > draft.rows {
            return Err(Error("EXPANSION_POSITION_OUT_OF_RANGE"));
        }
        draft.budget.charge(limit)?;
        let mut statement = draft.connection.prepare("SELECT ordinal,key,row FROM keyed_rows WHERE ordinal>=?1 ORDER BY ordinal LIMIT ?2").map_err(sqlite::error)?;
        let mut query = statement
            .query(params![
                i64::try_from(start).map_err(|_| Error("RESOURCE_LIMIT"))?,
                i64::try_from(limit).map_err(|_| Error("RESOURCE_LIMIT"))?
            ])
            .map_err(|e| db_error(e, &draft.budget))?;
        let mut result = Vec::new();
        let mut bytes = 0usize;
        while let Some(row) = query.next().map_err(|e| db_error(e, &draft.budget))? {
            let key = row
                .get_ref(1)
                .map_err(sqlite::error)?
                .as_blob()
                .map_err(|_| Error("STORAGE_IO"))?;
            let body = row
                .get_ref(2)
                .map_err(sqlite::error)?
                .as_blob()
                .map_err(|_| Error("STORAGE_IO"))?;
            bytes = bytes
                .checked_add(key.len())
                .and_then(|n| n.checked_add(body.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if bytes > draft.page_bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            draft.budget.charge(
                key.len()
                    .checked_add(body.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            result.push(KeyedRow {
                ordinal: usize::try_from(row.get::<_, i64>(0).map_err(sqlite::error)?)
                    .map_err(|_| Error("STORAGE_IO"))?,
                key: key.to_vec(),
                value: serde_json::from_slice(body).map_err(|_| Error("STORAGE_IO"))?,
            });
        }
        Ok(result)
    }
}

fn db_error(error: rusqlite::Error, budget: &Budget) -> Error {
    #[cfg(all(test, target_os = "linux"))]
    spill_tests::observe_db_error(&error);
    if error.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted)
        || budget.charge(0).is_err()
    {
        Error("RESOURCE_LIMIT")
    } else {
        sqlite::error(error)
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "expansion_spill_tests.rs"]
mod spill_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use flow_model::profile;
    use serde_json::json;

    fn profile() -> OperationalProfile {
        profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap()
    }

    #[test]
    fn json_lines_transport_refuses_truncation_duplicate_fields_and_oversized_lines() {
        let p = profile();
        let meter = || Arc::new(|_| Ok(())) as SharedMeter;
        for (raw, code) in [
            (b"\n".as_slice(), "INVALID_EXPANSION_STREAM"),
            (
                b"{\"key\":\"a\",\"inputs\":{}}".as_slice(),
                "INVALID_EXPANSION_STREAM",
            ),
            (
                b"{\"key\":\"a\",\"inputs\":{}}\n{\"key\":null,\"inputs\":{}}\n".as_slice(),
                "INVALID_EXPANSION_KEY",
            ),
            (
                b"{\"key\":\"a\",\"key\":\"b\",\"inputs\":{}}\n".as_slice(),
                "DUPLICATE_KEY",
            ),
        ] {
            assert_eq!(
                KeyedRowsDraft::read_json_lines(&p, &[], raw, meter())
                    .err()
                    .map(|e| e.0),
                Some(code)
            );
        }
        let oversized = vec![b' '; p.query_bytes + 1];
        assert_eq!(
            KeyedRowsDraft::read_json_lines(&p, &[], oversized.as_slice(), meter())
                .err()
                .map(|e| e.0),
            Some("RESOURCE_LIMIT")
        );
        let raw = b"{\"key\":\"a\",\"inputs\":{}}\n";
        let (rows, digest, count) =
            KeyedRowsDraft::read_json_lines(&p, &[], raw.as_slice(), meter()).unwrap();
        assert_eq!(rows.summary().rows, 1);
        assert_eq!(digest, flow_model::identity::blob_digest(raw));
        assert_eq!(count, raw.len() as u64);
        assert_eq!(
            KeyedRowsDraft::read_json_lines(
                &p,
                &[],
                raw.as_slice(),
                Arc::new(|_| Err(Error("RESOURCE_LIMIT")))
            )
            .err()
            .map(|e| e.0),
            Some("RESOURCE_LIMIT")
        );
    }
    fn row(key: &str) -> Value {
        json!({"key":key,"inputs":{}})
    }
    fn count(draft: &KeyedRowsDraft) -> i64 {
        draft
            .connection
            .query_row("SELECT count(*) FROM keyed_rows", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn scratch_is_file_temp_defensive_bounded_and_separate_from_main() {
        let p = profile();
        let draft = KeyedRowsDraft::new(&p, &[]).unwrap();
        for (pragma, expected) in [
            ("temp_store", 1),
            ("temp.page_size", 4096),
            ("temp.cache_size", -1024),
            (
                "temp.max_page_count",
                (p.limit("staging_bytes").unwrap() / 8192) as i64,
            ),
        ] {
            let actual: i64 = draft
                .connection
                .query_row(&format!("PRAGMA {pragma}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(actual, expected, "{pragma}");
        }
        let main: i64 = draft
            .connection
            .query_row("SELECT count(*) FROM main.sqlite_schema", [], |r| r.get(0))
            .unwrap();
        assert_eq!(main, 0);
        let settings = sqlite::settings(&draft.connection).unwrap();
        assert_eq!(settings["defensive"], true);
        assert_eq!(settings["trusted_schema"], false);
    }

    #[test]
    fn failed_page_actually_rolls_back_sql_prefix_including_unique_index() {
        let p = profile();
        for page in [
            vec![row("second"), row("first")],
            vec![row("second"), json!({"key":null,"inputs":{}})],
        ] {
            let mut draft = KeyedRowsDraft::new(&p, &[]).unwrap();
            draft.append_page(&[row("first")]).unwrap();
            assert!(draft.append_page(&page).is_err());
            assert_eq!(draft.accepted_rows(), 1);
            assert_eq!(count(&draft), 1);
            let second: i64 = draft
                .connection
                .query_row(
                    "SELECT count(*) FROM keyed_rows WHERE key=?1",
                    [b"second".as_slice()],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(second, 0);
            assert!(draft.connection.is_autocommit());
            assert!(draft.poisoned);
        }
    }

    #[test]
    fn reached_key_byte_page_and_cardinality_limits_poison_without_prefix() {
        let p = profile();
        for mode in 0..4 {
            let mut draft = KeyedRowsDraft::new(&p, &[]).unwrap();
            draft.append_page(&[row("first")]).unwrap();
            match mode {
                0 => draft.max_map_bytes = draft.bytes,
                1 => draft.page_bytes = 1,
                2 => draft.max_rows = 1,
                _ => draft.max_bytes = draft.bytes,
            }
            assert_eq!(
                draft.append_page(&[row("second")]),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(count(&draft), 1);
            assert_eq!(
                draft.finish().err().map(|e| e.0),
                Some("INVALID_EXPANSION_DRAFT")
            );
        }
    }

    #[test]
    fn work_and_deadline_refuse_append_finish_and_paging() {
        let p = profile();
        for deadline in [false, true] {
            let mut draft = KeyedRowsDraft::new(&p, &[]).unwrap();
            if deadline {
                draft.budget = Arc::new(Budget {
                    left: AtomicUsize::new(100),
                    deadline: crate::deadline_clock::now(),
                    transaction_control: AtomicBool::new(false),
                    inherited: None,
                });
                let progress = Arc::clone(&draft.budget);
                draft
                    .connection
                    .progress_handler(1, Some(move || progress.charge(1).is_err()))
                    .unwrap();
            } else {
                draft.budget.left.store(0, Ordering::Relaxed);
            }
            assert_eq!(draft.append_page(&[row("a")]), Err(Error("RESOURCE_LIMIT")));
            assert!(draft.poisoned);
        }
        let draft = KeyedRowsDraft::new(&p, &[]).unwrap();
        draft.budget.left.store(0, Ordering::Relaxed);
        assert_eq!(draft.finish().err().map(|e| e.0), Some("RESOURCE_LIMIT"));
        let valid = KeyedRowsDraft::new(&p, &[]).unwrap().finish().unwrap();
        valid.draft.budget.left.store(0, Ordering::Relaxed);
        assert_eq!(valid.page(0, 1).err().map(|e| e.0), Some("RESOURCE_LIMIT"));
    }

    #[test]
    fn every_short_append_budget_rolls_back_and_preserves_prior_page() {
        let p = profile();
        let page = [row("a"), row("b")];
        let mut measured = KeyedRowsDraft::new(&p, &[]).unwrap();
        measured.append_page(&[row("prior")]).unwrap();
        let before = measured.budget.left.load(Ordering::Relaxed);
        measured.append_page(&page).unwrap();
        let cost = before - measured.budget.left.load(Ordering::Relaxed);
        assert!(cost > 1);
        for allowance in 0..=cost {
            let mut draft = KeyedRowsDraft::new(&p, &[]).unwrap();
            draft.append_page(&[row("prior")]).unwrap();
            draft.budget.left.store(allowance, Ordering::Relaxed);
            let outcome = draft.append_page(&page);
            if allowance == cost {
                assert_eq!(outcome, Ok(()));
                assert_eq!(draft.budget.left.load(Ordering::Relaxed), 0);
                assert_eq!(draft.accepted_rows(), 3);
            } else {
                assert_eq!(outcome, Err(Error("RESOURCE_LIMIT")));
                assert!(draft.poisoned);
                assert_eq!(draft.accepted_rows(), 1);
            }
            // Replenishment is test-only, solely to inspect the actual SQL state.
            draft.budget.left.store(10000, Ordering::Relaxed);
            assert!(!draft.budget.transaction_control.load(Ordering::Relaxed));
            assert!(draft.connection.is_autocommit());
            assert_eq!(count(&draft), if allowance == cost { 3 } else { 1 });
            let failed_keys: i64 = draft
                .connection
                .query_row(
                    "SELECT count(*) FROM keyed_rows WHERE key IN (?1,?2)",
                    params![b"a".as_slice(), b"b".as_slice()],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(failed_keys, if allowance == cost { 2 } else { 0 });
        }
    }
}
