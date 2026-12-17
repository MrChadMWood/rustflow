//! Passive read join for bounded cross-run capture ordering.

use super::*;
use flow_core::capture_order::{
    self, ApplicationEvidence, AuthorizedOrder, CompleteHistory, EvidenceSnapshot, HistoryStart,
    InitialBoundary, OrderPlan,
};
use flow_model::{
    identity::blob_digest,
    native_consumption::ConsumptionScope,
    native_selection::ExactCaptureRequest,
    native_task::{CaptureBatchPage, EmptyCapture, MAX_CAPTURE_BATCH_PAGE},
};
use std::collections::BTreeMap;

#[cfg(target_os = "linux")]
pub(super) mod declared_json;
#[cfg(target_os = "linux")]
pub use declared_json::{
    SEALED_JSON_SOURCE_PREFIX, SealedJsonCaptureState, sealed_json_capture_invocation,
};

#[cfg(all(test, target_os = "linux"))]
mod tests;

/// Bound the coverage scan even when most source acceptances completed empty.
pub const MAX_ORIGIN_CUT: i64 = 4096;

/// Exact native records declared by the trusted caller. The read verifies that
/// these are adjacent nonempty acceptances of the authorized source and cut.
/// The prior batch is context only, not selectable in this read.
#[derive(Debug, Clone, Copy)]
pub struct CaptureOrderSuffix<'a> {
    pub prior: InitialBoundary<'a>,
    pub first: InitialBoundary<'a>,
}

/// Stable operation of one declared `AtomicGroupInSourceOrder` load, shared by
/// SQLite and PostgreSQL. Cut, page, reader, run and target incarnation cannot
/// manufacture a new operation for the same ordered members; per-member
/// application keys separately exclude overlapping or regrouped loads.
pub fn atomic_group_operation(scope: &ConsumptionScope, inputs: &[String]) -> Option<String> {
    if inputs.is_empty() {
        return None;
    }
    let bytes = serde_json::to_vec(&(
        "rustflow/ordered-atomic-capture-operation/v1",
        scope.digest(),
        inputs,
    ))
    .ok()?;
    Some(blob_digest(&bytes))
}

/// The two exact source-window pins come from trusted schedule preparation.
/// Revision adjacency alone is not proof that they are the expected days.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletedEmptyOrder {
    pub prior_window: String,
    pub next_window: String,
    pub condition: EmptyPredecessorCondition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EmptyPredecessorCondition {
    TaskSuccess,
    Materialization,
}

impl CompletedEmptyOrder {
    pub fn policy_digest(&self) -> Option<String> {
        if !valid_digest(&self.prior_window)
            || !valid_digest(&self.next_window)
            || self.prior_window == self.next_window
        {
            return None;
        }
        let condition = match self.condition {
            EmptyPredecessorCondition::TaskSuccess => "task-success",
            EmptyPredecessorCondition::Materialization => "materialization",
        };
        Some(blob_digest(
            format!(
                "rustflow/completed-empty-order/v1\0{condition}\0{}\0{}",
                self.prior_window, self.next_window
            )
            .as_bytes(),
        ))
    }
}

/// Bound the retained dense calendar so a recipe stays within one exact request.
pub const MAX_DENSE_CALENDAR_WINDOWS: usize = 256;

/// Trusted dense civil calendar from schedule preparation: the exact source
/// window of each consecutive slot, starting with the scope's origin batch.
/// A strict successor needs explicit coverage of every slot between its
/// prior nonempty batch and itself. Revision adjacency or a sparse gap is
/// never coverage; only an exact accepted completed-empty capture of that
/// slot's window is.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DenseCalendarOrder {
    pub windows: Vec<String>,
}

impl DenseCalendarOrder {
    pub fn policy_digest(&self) -> Option<String> {
        let distinct: std::collections::BTreeSet<_> = self.windows.iter().collect();
        if !(2..=MAX_DENSE_CALENDAR_WINDOWS).contains(&self.windows.len())
            || distinct.len() != self.windows.len()
            || !self.windows.iter().all(|window| valid_digest(window))
        {
            return None;
        }
        Some(blob_digest(
            format!(
                "rustflow/dense-calendar-order/v1\0{}",
                self.windows.join("\0")
            )
            .as_bytes(),
        ))
    }

    pub(super) fn slot(&self, window: &str) -> Option<usize> {
        self.windows.iter().position(|slot| slot == window)
    }
}

/// Explicit coverage of one dense slot after an exact prior nonempty batch:
/// an accepted completed-empty capture of exactly `window` in the bounded
/// source range after `prior`, and no nonempty capture of that window there.
/// The read is fresh: a later empty repair poll can supply missing coverage,
/// while a nonempty capture of the slot withholds it (the slot has data).
pub(super) fn dense_slot_covered(
    conn: &Connection,
    namespace: &str,
    source: &str,
    prior: InitialBoundary<'_>,
    window: &str,
) -> Result<bool> {
    let mut query = conn.prepare(
        "SELECT revision, commit_id, batch_digest IS NOT NULL FROM source_capture
         WHERE source = ?1 AND revision > ?2 AND revision <= ?3 AND window = ?4
         ORDER BY revision",
    )?;
    let rows = query
        .query_map(
            params![
                source,
                prior.revision,
                prior.revision + MAX_ORIGIN_CUT,
                window
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            },
        )?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut covered = false;
    for (revision, commit, nonempty) in rows {
        if nonempty {
            return Ok(false);
        }
        let pin = InitialBoundary {
            revision,
            commit: &commit,
        };
        covered |= completed_empty(conn, namespace, source, pin, window)?.is_some();
    }
    Ok(covered)
}

/// One retained read, with no credentials, live authority, or dispatch rights.
pub struct CaptureOrderRead {
    namespace: String,
    source: String,
    scope: ConsumptionScope,
    page: CaptureBatchPage,
    has_prior: bool,
    confirmed: BTreeMap<String, String>,
}

impl CaptureOrderRead {
    /// Internal backend handoff. The reader must verify coverage, receipt and
    /// application membership in one snapshot before calling this constructor.
    #[doc(hidden)]
    pub fn from_verified_read(
        order: &AuthorizedOrder<'_>,
        page: CaptureBatchPage,
        suffix: Option<CaptureOrderSuffix<'_>>,
        confirmed: BTreeMap<String, String>,
    ) -> std::result::Result<Self, flow_model::Error> {
        check_suffix(&page, suffix)?;
        Ok(Self {
            namespace: order.namespace.into(),
            source: order.source.into(),
            scope: order.scope.clone(),
            page,
            has_prior: suffix.is_some(),
            confirmed,
        })
    }

    pub fn plan<'a>(
        &'a self,
        order: &AuthorizedOrder<'a>,
        proposal: &ExactCaptureRequest,
    ) -> std::result::Result<OrderPlan<'a>, flow_model::Error> {
        let applications = self
            .confirmed
            .iter()
            .map(|(id, receipt)| (id.as_str(), ApplicationEvidence::Confirmed { receipt }))
            .collect();
        let (start, batches) = if self.has_prior {
            (
                HistoryStart::After(&self.page.batches[0]),
                &self.page.batches[1..],
            )
        } else {
            (HistoryStart::SourceOrigin, self.page.batches.as_slice())
        };
        capture_order::plan(
            order,
            Some(&CompleteHistory {
                namespace: &self.namespace,
                source: &self.source,
                cut: self.page.cut_revision,
                start,
                batches,
            }),
            proposal,
            &EvidenceSnapshot {
                scope: &self.scope,
                source: &self.source,
                cut: self.page.cut_revision,
                applications: &applications,
            },
        )
    }
}

/// Exclusive SQL range boundary, including the prior capture in the read.
#[doc(hidden)]
pub fn coverage_after(
    cut: i64,
    suffix: Option<CaptureOrderSuffix<'_>>,
) -> std::result::Result<i64, flow_model::Error> {
    let after = if let Some(suffix) = suffix {
        if suffix.prior.revision <= 0
            || suffix.first.revision <= suffix.prior.revision
            || suffix.first.revision > cut
            || !valid_key(suffix.prior.commit)
            || !valid_key(suffix.first.commit)
            || suffix.prior.commit == suffix.first.commit
        {
            return Err(INVALID_SUFFIX);
        }
        suffix.prior.revision - 1
    } else {
        0
    };
    if cut < after || cut - after > MAX_ORIGIN_CUT {
        return Err(flow_model::Error("CAPTURE_ORDER_LIMIT"));
    }
    Ok(after)
}

const INVALID_SUFFIX: flow_model::Error =
    flow_model::Error("CAPTURE_ORDER_SUFFIX_BOUNDARY_MISMATCH");

fn check_suffix(
    page: &CaptureBatchPage,
    suffix: Option<CaptureOrderSuffix<'_>>,
) -> std::result::Result<(), flow_model::Error> {
    if let Some(suffix) = suffix {
        for (index, pin) in [suffix.prior, suffix.first].into_iter().enumerate() {
            if !page.batches.get(index).is_some_and(|batch| {
                batch.capture.revision() == Some(pin.revision) && batch.commit == pin.commit
            }) {
                return Err(INVALID_SUFFIX);
            }
        }
    }
    Ok(())
}

/// Existing readers are deliberately permissive page readers. Here, require
/// contiguous source revisions and no unjoined/misclassified capture rows.
#[doc(hidden)]
pub fn check_coverage(
    page: &CaptureBatchPage,
    cut: i64,
    after: i64,
    revisions: i64,
    nonempty: i64,
    joined: i64,
) -> std::result::Result<(), flow_model::Error> {
    if page.next_after.is_some() {
        return Err(flow_model::Error("CAPTURE_ORDER_LIMIT"));
    }
    if page.cut_revision != cut
        || cut.checked_sub(after) != Some(revisions)
        || joined != revisions
        || nonempty != page.batches.len() as i64
    {
        return Err(flow_model::Error("INCOMPLETE_CAPTURE_ORDER_HISTORY"));
    }
    Ok(())
}

impl SqliteTaskStore {
    /// Verify exact completed-empty source evidence in a single passive read.
    /// A generic successful receipt, missing capture, other window or nonempty
    /// capture is not completed-empty evidence. This grants no claim authority.
    pub fn read_completed_empty_capture(
        &self,
        source: &str,
        pin: InitialBoundary<'_>,
        window: &str,
    ) -> Result<Option<Receipt>> {
        require(
            valid_key(source) && valid_key(pin.commit) && pin.revision > 0 && valid_digest(window),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let receipt = completed_empty(&tx, &self.deployment.namespace, source, pin, window)?;
        tx.commit()?;
        Ok(receipt)
    }

    /// Read source-origin history and positive evidence for the independently
    /// authorized scope, without looking up or calling a destination.
    pub fn read_capture_order(&self, order: &AuthorizedOrder<'_>) -> Result<CaptureOrderRead> {
        self.read_capture_order_window(order, None)
    }

    /// Read only a bounded suffix and its exact, independently pinned predecessor.
    pub fn read_capture_order_suffix(
        &self,
        order: &AuthorizedOrder<'_>,
        suffix: CaptureOrderSuffix<'_>,
    ) -> Result<CaptureOrderRead> {
        self.read_capture_order_window(order, Some(suffix))
    }

    fn read_capture_order_window(
        &self,
        order: &AuthorizedOrder<'_>,
        suffix: Option<CaptureOrderSuffix<'_>>,
    ) -> Result<CaptureOrderRead> {
        require(order.namespace == self.deployment.namespace && valid_key(order.source))?;
        let after = coverage_after(order.cut, suffix).map_err(CommandError::Selection)?;
        let tx = self.conn.unchecked_transaction()?;
        let identity: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![order.namespace, self.deployment.incarnation], |r| r.get(0),
        )?;
        if !identity {
            return Err(Rejection::Inactive.into());
        }
        super::ordered_consumption::require_order_read_scope(&tx, order)?;
        let read = read_window(&tx, order, suffix, after)?;
        tx.commit()?;
        Ok(read)
    }
}

pub(super) fn completed_empty(
    conn: &Connection,
    namespace: &str,
    source: &str,
    pin: InitialBoundary<'_>,
    window: &str,
) -> Result<Option<Receipt>> {
    let Some(capture) = checkpoint::lookup_capture(conn, pin.commit)? else {
        return Ok(None);
    };
    if capture.source != source
        || capture.revision() != Some(pin.revision)
        || capture.window != window
    {
        return Ok(None);
    }
    let (nonempty, bundled, captured): (bool, bool, bool) = conn.query_row(
        "SELECT c.batch_digest IS NOT NULL, a.bundle IS NOT NULL, a.captured
         FROM source_capture c JOIN accepted a USING (commit_id) WHERE c.commit_id = ?1",
        [pin.commit],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    if !captured || nonempty != bundled {
        return Err(CommandError::Format);
    }
    if nonempty {
        return Ok(None);
    }
    let receipt = lookup(conn, namespace, pin.commit)?.ok_or(CommandError::Format)?;
    if receipt.completion.status != OutcomeStatus::Succeeded
        || capture.outcome_digest().as_deref() != Some(&receipt.completion.outcome)
    {
        return Err(CommandError::Format);
    }
    Ok(Some(receipt))
}

pub(super) fn read_window(
    conn: &Connection,
    order: &AuthorizedOrder<'_>,
    suffix: Option<CaptureOrderSuffix<'_>>,
    after: i64,
) -> Result<CaptureOrderRead> {
    let page = super::checkpoint::capture_batches(
        conn,
        order.namespace,
        order.source,
        order.cut,
        after,
        MAX_CAPTURE_BATCH_PAGE,
    )?;
    let (total, nonempty, joined) = conn.query_row(
        "SELECT count(*), count(c.batch_digest), count(a.commit_id)
             FROM source_capture c LEFT JOIN accepted a ON a.commit_id = c.commit_id AND a.succeeded
             AND a.captured AND (a.bundle IS NOT NULL) = (c.batch_digest IS NOT NULL)
             WHERE c.source = ?1 AND c.revision > ?2 AND c.revision <= ?3",
        params![order.source, after, order.cut],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    check_coverage(&page, order.cut, after, total, nonempty, joined)
        .map_err(CommandError::Selection)?;
    check_empty_coverage(conn, order, after)?;
    let confirmed = confirmations(conn, order, &page)?;
    CaptureOrderRead::from_verified_read(order, page, suffix, confirmed)
        .map_err(CommandError::Selection)
}

fn check_empty_coverage(conn: &Connection, order: &AuthorizedOrder<'_>, after: i64) -> Result<()> {
    let mut query = conn.prepare(
        "SELECT c.revision, c.cursor, c.window, c.schema, a.digest
        FROM source_capture c JOIN accepted a USING (commit_id)
        WHERE c.source = ?1 AND c.revision > ?2 AND c.revision <= ?3 AND c.batch_digest IS NULL",
    )?;
    let mut rows = query.query(params![order.source, after, order.cut])?;
    while let Some(row) = rows.next()? {
        let empty = EmptyCapture {
            source: order.source.into(),
            expected_revision: row.get::<_, i64>(0)? - 1,
            next_cursor: row.get(1)?,
            window: row.get(2)?,
            schema: row.get(3)?,
        };
        if empty.outcome_digest().as_deref()
            != Some(row.get_ref(4)?.as_str().map_err(|_| CommandError::Format)?)
        {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}

fn confirmations(
    conn: &Connection,
    order: &AuthorizedOrder<'_>,
    page: &CaptureBatchPage,
) -> Result<BTreeMap<String, String>> {
    let scope = order.scope.digest();
    let ids: Vec<_> = page
        .batches
        .iter()
        .flat_map(|b| &b.materializations)
        .map(|m| &m.id)
        .collect();
    let keys = serde_json::to_string(&ids).map_err(|_| CommandError::Format)?;
    let mut query = conn.prepare(
        "SELECT materialization, commit_id FROM consumed_input
        WHERE scope = ?1 AND materialization IN (SELECT value FROM json_each(?2))",
    )?;
    let mut rows = query.query(params![scope, keys])?;
    let mut by_commit = BTreeMap::<String, Vec<String>>::new();
    while let Some(row) = rows.next()? {
        by_commit.entry(row.get(1)?).or_default().push(row.get(0)?);
    }
    let mut confirmed = BTreeMap::new();
    for (commit, ids) in by_commit {
        let (_, confirmation) =
            super::consumption::read_confirmation(conn, order.namespace, order.scope, &commit)?;
        for id in ids {
            if !confirmation.applied().contains(&id) {
                return Err(CommandError::Format);
            }
            confirmed.insert(id, confirmation.receipt_digest().into());
        }
    }
    Ok(confirmed)
}
