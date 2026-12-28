//! What a run is pinned to: each domain its plan uses at one revision (the
//! definition at it, and membership at it), the cut instant, and the
//! run's selection. Submission writes the pins (`run_partition`); every
//! later reader rebuilds them from those rows, so requirements never move.

use super::document;
use flow_core::slices::{Domains, Membership, Selections};
use flow_store_api::partitions::RunPartitionRow;
use flow_store_api::{RunRow, StoreError, StoreResult, Tx};
use std::cell::RefCell;
use std::collections::BTreeMap;

/// A run's pins.
#[derive(Debug, Clone)]
pub struct Pins {
    /// Domain to its pinned revision.
    pub revisions: BTreeMap<String, i64>,
    /// Domain to its stored definition document at that revision.
    pub documents: BTreeMap<String, String>,
    pub domains: Domains,
    pub selections: Selections,
    /// The cut, Unix seconds: the run's creation. A time partition is a
    /// member once its window has ended at it.
    pub cut_s: i64,
}

impl Pins {
    /// Pins from their parts; the domains are built from the documents.
    pub fn new(
        revisions: BTreeMap<String, i64>,
        documents: BTreeMap<String, String>,
        selections: Selections,
        created_at_ms: i64,
    ) -> Result<Self, flow_core::slices::Diagnostic> {
        let domains = document::build(&documents)?;
        Ok(Self {
            revisions,
            documents,
            domains,
            selections,
            cut_s: created_at_ms.div_euclid(1000),
        })
    }

    /// No domain: the pins of a run whose plan has partition ports but
    /// uses no domain (every port on an unpartitioned asset).
    pub fn empty(created_at_ms: i64) -> Self {
        Self::new(
            BTreeMap::new(),
            BTreeMap::new(),
            Selections::new(),
            created_at_ms,
        )
        .expect("no domain builds")
    }

    /// The pins `run` stored at submission, or `None` for a run without
    /// partitions.
    pub fn load<T: Tx + ?Sized>(tx: &mut T, run: &RunRow) -> StoreResult<Option<Self>> {
        let rows = tx.load_run_partitions(&run.run)?;
        if rows.is_empty() {
            return Ok(None);
        }
        Self::from_rows(tx, run, &rows).map(Some)
    }

    pub(crate) fn from_rows<T: Tx + ?Sized>(
        tx: &mut T,
        run: &RunRow,
        rows: &[RunPartitionRow],
    ) -> StoreResult<Self> {
        let corrupt = |what: String| StoreError::Corrupt(format!("run {}: {what}", run.run));
        let mut revisions = BTreeMap::new();
        let mut documents = BTreeMap::new();
        let mut selected = serde_json::Map::new();
        for row in rows {
            let definition = tx
                .load_partition_domain_revision(&row.domain, row.revision)?
                .ok_or_else(|| {
                    corrupt(format!(
                        "domain {} has no revision {}",
                        row.domain, row.revision
                    ))
                })?;
            revisions.insert(row.domain.clone(), row.revision);
            documents.insert(row.domain.clone(), definition.document);
            let selection: serde_json::Value = serde_json::from_str(&row.selection)
                .map_err(|_| corrupt(format!("selection of {} does not parse", row.domain)))?;
            if !selection.is_null() {
                selected.insert(row.domain.clone(), selection);
            }
        }
        let selections = Selections::parse(&serde_json::Value::Object(selected))
            .map_err(|why| corrupt(format!("selection: {why}")))?;
        Self::new(revisions, documents, selections, run.created_at_ms)
            .map_err(|why| corrupt(format!("domains: {why}")))
    }
}

/// Membership at the pinned revisions, read from `partition_member` rows
/// through the open transaction. Reads take no lock: member rows are
/// history. The first store error is kept for [`Self::finish`]; the
/// library sees it as a membership failure.
pub struct StoreMembership<'t, T: Tx + ?Sized> {
    tx: RefCell<&'t mut T>,
    revisions: &'t BTreeMap<String, i64>,
    error: RefCell<Option<StoreError>>,
}

impl<'t, T: Tx + ?Sized> StoreMembership<'t, T> {
    pub fn new(tx: &'t mut T, revisions: &'t BTreeMap<String, i64>) -> Self {
        Self {
            tx: RefCell::new(tx),
            revisions,
            error: RefCell::new(None),
        }
    }

    /// The store error a read met, if any.
    pub fn finish(self) -> Option<StoreError> {
        self.error.into_inner()
    }

    fn read<R>(
        &self,
        domain: &str,
        read: impl FnOnce(&mut T, i64) -> StoreResult<R>,
    ) -> Result<R, String> {
        let Some(revision) = self.revisions.get(domain) else {
            return Err(format!("domain {domain} is not pinned"));
        };
        let mut tx = self.tx.borrow_mut();
        read(&mut **tx, *revision).map_err(|error| {
            let message = error.to_string();
            self.error.borrow_mut().get_or_insert(error);
            message
        })
    }
}

impl<T: Tx + ?Sized> Membership for StoreMembership<'_, T> {
    fn ordinal(&self, domain: &str, key: &str) -> Result<Option<i64>, String> {
        self.read(domain, |tx, revision| {
            Ok(tx
                .load_partition_member_at(domain, key, revision)?
                .map(|row| row.ordinal))
        })
    }

    fn after(
        &self,
        domain: &str,
        after: Option<i64>,
        limit: usize,
    ) -> Result<Vec<(String, i64)>, String> {
        let limit = u32::try_from(limit).unwrap_or(u32::MAX);
        self.read(domain, |tx, revision| {
            Ok(tx
                .load_partition_members(domain, revision, after, limit)?
                .into_iter()
                .map(|row| (row.key, row.ordinal))
                .collect())
        })
    }

    fn last(&self, domain: &str, count: usize) -> Result<Vec<(String, i64)>, String> {
        let count = u32::try_from(count).unwrap_or(u32::MAX);
        self.read(domain, |tx, revision| {
            Ok(tx
                .load_partition_members_last(domain, revision, count)?
                .into_iter()
                .map(|row| (row.key, row.ordinal))
                .collect())
        })
    }
}
