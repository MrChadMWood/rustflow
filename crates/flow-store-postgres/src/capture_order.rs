//! Passive repeatable-read counterpart of the SQLite ordering reader.

use super::*;
use flow_core::capture_order::AuthorizedOrder;
use flow_model::{
    native_consumption::{ConsumptionConfirmation, ConsumptionScope},
    native_task::{CaptureBatchPage, EmptyCapture, MAX_CAPTURE_BATCH_PAGE},
};
use flow_store::native_task::capture_order::{
    CaptureOrderRead, CaptureOrderSuffix, check_coverage, coverage_after,
};
use std::collections::BTreeMap;

impl PostgresTasks {
    /// Read origin-complete capture history and positive scoped evidence from
    /// one passive snapshot. No destination calls or claim authority.
    pub fn read_capture_order(
        &self,
        order: &AuthorizedOrder<'_>,
    ) -> Result<CaptureOrderRead, Error> {
        self.read_capture_order_window(order, None)
    }

    /// Read only a bounded suffix and its exact, independently pinned predecessor.
    pub fn read_capture_order_suffix(
        &self,
        order: &AuthorizedOrder<'_>,
        suffix: CaptureOrderSuffix<'_>,
    ) -> Result<CaptureOrderRead, Error> {
        self.read_capture_order_window(order, Some(suffix))
    }

    fn read_capture_order_window(
        &self,
        order: &AuthorizedOrder<'_>,
        suffix: Option<CaptureOrderSuffix<'_>>,
    ) -> Result<CaptureOrderRead, Error> {
        validate(order.namespace == self.deployment.namespace && valid_key(order.source))?;
        self.inspect(|tx| {
            ordered_consumption::require_order_read_scope(tx, order)?;
            Self::read_order_window(tx, order, suffix)
        })
    }

    pub(super) fn read_order_window(
        tx: &mut impl TransactionSql,
        order: &AuthorizedOrder<'_>,
        suffix: Option<CaptureOrderSuffix<'_>>,
    ) -> Result<CaptureOrderRead, Error> {
        let (page, confirmed) = Self::read_order_evidence(tx, order, suffix)?;
        CaptureOrderRead::from_verified_read(order, page, suffix, confirmed)
            .map_err(Error::Selection)
    }

    pub(super) fn read_order_evidence(
        tx: &mut impl TransactionSql,
        order: &AuthorizedOrder<'_>,
        suffix: Option<CaptureOrderSuffix<'_>>,
    ) -> Result<(CaptureBatchPage, BTreeMap<String, String>), Error> {
        let after = coverage_after(order.cut, suffix).map_err(Error::Selection)?;
        Self::read_order_range(tx, order, after)
    }

    /// Verify a complete interval; the sensor supplies its retained prefix.
    pub(super) fn read_order_range(
        tx: &mut impl TransactionSql,
        order: &AuthorizedOrder<'_>,
        after: i64,
    ) -> Result<(CaptureBatchPage, BTreeMap<String, String>), Error> {
        let local = ordered_consumption::local_orders_kind(
            order.scope.target(),
            order.scope.consumer(),
            None,
        )?
        .is_some();
        let page = Self::read_capture_batches_for(
            tx,
            order.namespace,
            order.source,
            order.cut,
            after,
            MAX_CAPTURE_BATCH_PAGE,
            local,
        )?;
        let coverage = tx.query_one(
            "SELECT count(*), count(c.batch_digest), count(a.commit_id)
                 FROM flow_native_v1.source_capture c LEFT JOIN flow_native_v1.acceptance a
                 ON a.commit_id = c.commit_id AND a.succeeded AND a.captured
                 AND a.bundled = (c.batch_digest IS NOT NULL)
                 WHERE c.source = $1 AND c.revision > $2 AND c.revision <= $3",
            &[&order.source, &after, &order.cut],
        )?;
        check_coverage(
            &page,
            order.cut,
            after,
            coverage.try_get(0)?,
            coverage.try_get(1)?,
            coverage.try_get(2)?,
        )
        .map_err(Error::Selection)?;
        check_empty_coverage(tx, order, after, local)?;
        let confirmed = confirmations(tx, order, &page)?;
        Ok((page, confirmed))
    }
}

fn check_empty_coverage(
    tx: &mut impl TransactionSql,
    order: &AuthorizedOrder<'_>,
    after: i64,
    local: bool,
) -> Result<(), Error> {
    let rows = tx.query(
        "SELECT c.revision,c.next_cursor,c.window_digest,c.schema_digest,a.outcome,c.commit_id
        FROM flow_native_v1.source_capture c JOIN flow_native_v1.acceptance a USING (commit_id)
        WHERE c.source = $1 AND c.revision > $2 AND c.revision <= $3 AND c.batch_digest IS NULL",
        &[&order.source, &after, &order.cut],
    )?;
    for row in rows {
        let empty = EmptyCapture {
            source: order.source.into(),
            expected_revision: row.try_get::<_, i64>(0)? - 1,
            next_cursor: row.try_get(1)?,
            window: row.try_get(2)?,
            schema: row.try_get(3)?,
        };
        if empty.outcome_digest().as_deref() != Some(row.try_get(4)?) {
            return Err(Error::Invariant);
        }
        if local {
            checkpoint::validate_ordered_history(
                tx,
                order.namespace,
                row.try_get(5)?,
                &empty,
                None,
            )?;
        }
    }
    Ok(())
}

fn confirmations(
    tx: &mut impl TransactionSql,
    order: &AuthorizedOrder<'_>,
    page: &CaptureBatchPage,
) -> Result<BTreeMap<String, String>, Error> {
    let ids: Vec<_> = page
        .batches
        .iter()
        .flat_map(|b| &b.materializations)
        .map(|m| m.id.as_str())
        .collect();
    let rows = tx.query(
        "SELECT materialization, commit_id FROM flow_native_v1.consumed_input
        WHERE scope = $1 AND materialization = ANY($2)",
        &[&order.scope.digest(), &ids],
    )?;
    let mut by_commit = BTreeMap::<String, Vec<String>>::new();
    for row in rows {
        by_commit
            .entry(row.try_get(1)?)
            .or_default()
            .push(row.try_get(0)?);
    }
    let mut confirmed = BTreeMap::new();
    for (commit, ids) in by_commit {
        let (_, confirmation) = confirmed_receipt(tx, order.namespace, order.scope, &commit)?;
        for id in ids {
            if !confirmation.applied().contains(&id) {
                return Err(Error::Invariant);
            }
            confirmed.insert(id, confirmation.receipt_digest().into());
        }
    }
    Ok(confirmed)
}

pub(super) fn confirmed_receipt(
    tx: &mut impl TransactionSql,
    namespace: &str,
    scope: &ConsumptionScope,
    commit: &str,
) -> Result<(Receipt, ConsumptionConfirmation), Error> {
    validate(valid_key(commit))?;
    let row = tx.query_opt(LOOKUP, &[&commit])?.ok_or(Error::Invariant)?;
    if row.try_get::<_, bool>(10)? || row.try_get::<_, Option<&[u8]>>(11)?.is_some() {
        return Err(Error::Invariant);
    }
    let confirmation = ConsumptionConfirmation::parse_retained(row.try_get(12)?, namespace)
        .map_err(|_| Error::Invariant)?;
    let receipt = receipt(row, namespace);
    let completion = &receipt.completion;
    let id = &completion.fence.invocation;
    ordered_consumption::local_orders_kind(scope.target(), scope.consumer(), Some(&id.run))?;
    let pins = tx
        .query_opt(
            "SELECT inputs,consumption_contract,output_contract
        FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)",
            &params(id),
        )?
        .ok_or(Error::Invariant)?;
    let contract: &str = pins.try_get(1)?;
    if !valid_fence(&completion.fence)
        || completion.status != OutcomeStatus::Succeeded
        || confirmation.scope() != scope
        || confirmation.outcome_digest() != completion.outcome
        || confirmation.selection_digest() != pins.try_get::<_, &str>(0)?
        || confirmation.contract_digest() != contract
        || contract != pins.try_get::<_, &str>(2)?
    {
        return Err(Error::Invariant);
    }
    Ok((receipt, confirmation))
}
