//! Atomic source progress for completed-empty and materialized captures.

use super::*;
use flow_model::native_task::{
    AcceptedCaptureBatch, CaptureBatchPage, Checkpoint, EmptyCapture, STOCK_ORDERS_STREAM,
    STOCK_ORDINARY_ORDERS_POLL,
};
use flow_model::result_bundle::NativeMaterialization;

mod linked_input;
pub use linked_input::OrdinaryCaptureInput;

#[cfg(target_os = "linux")]
pub(super) const LANDING_CLOCK_SCHEMA: &str = include_str!("capture_landing_clock.sql");

impl SqliteTaskStore {
    /// Plan a bounded page of accepted inputs without authorizing dispatch.
    pub fn plan_capture_inputs(
        &self,
        request: &flow_model::native_selection::CaptureSelectionRequest<'_>,
    ) -> Result<flow_model::native_selection::CaptureSelection> {
        plan_capture_inputs(&self.conn, &self.deployment.namespace, request)
    }

    pub fn checkpoint(&self, source: &str) -> Result<Checkpoint> {
        require(valid_key(source))?;
        read_checkpoint(&self.conn, source)
    }

    /// Page whole nonempty batches at a previously observed source revision.
    /// This is historical metadata, not a claim or consumption decision.
    pub fn capture_batches(
        &self,
        source: &str,
        cut: i64,
        after: i64,
        limit: u32,
    ) -> Result<CaptureBatchPage> {
        capture_batches(
            &self.conn,
            &self.deployment.namespace,
            source,
            cut,
            after,
            limit,
        )
    }

    pub fn complete_empty_capture(
        &mut self,
        completion: &Completion,
        capture: &EmptyCapture,
    ) -> Result<Receipt> {
        require(
            completion.status == OutcomeStatus::Succeeded
                && capture.outcome_digest().as_deref() == Some(completion.outcome.as_str()),
        )?;
        self.complete_prepared(completion, None, Some(capture))
    }

    /// Resolve an exact issued poll at its original acceptance cut, without
    /// consulting the source or CAS. A missing receipt does not settle the task.
    #[cfg(target_os = "linux")]
    pub fn read_ordinary_orders_capture(
        &self,
        invocation: &Invocation,
        capture: &EmptyCapture,
        commit: &str,
    ) -> Result<Option<(Receipt, Vec<NativeMaterialization>)>> {
        let tx = self.conn.unchecked_transaction()?;
        let result = self.read_ordinary_orders_capture_at(&tx, invocation, capture, commit)?;
        tx.commit()?;
        Ok(result)
    }

    #[cfg(target_os = "linux")]
    fn read_ordinary_orders_capture_at(
        &self,
        tx: &Connection,
        invocation: &Invocation,
        capture: &EmptyCapture,
        commit: &str,
    ) -> Result<Option<(Receipt, Vec<NativeMaterialization>)>> {
        require(
            invocation.is_valid()
                && is_ordinary_orders(&invocation.id, &invocation.definition)
                && matches_ordinary_orders_position(&invocation.id, capture)
                && ordinary_orders_inputs(&invocation.inputs, capture)
                && valid_key(commit),
        )?;
        let Some(stored) = read_invocation(tx, &invocation.id)? else {
            require(lookup(tx, &self.deployment.namespace, commit)?.is_none())?;
            return Ok(None);
        };
        require(&stored.invocation == invocation)?;
        let Some(receipt) = lookup(tx, &self.deployment.namespace, commit)? else {
            return Ok(None);
        };
        let completion = &receipt.completion;
        require(
            completion.fence.deployment == self.deployment
                && completion.fence.invocation == invocation.id
                && completion.fence.epoch == 1
                && completion.status == OutcomeStatus::Succeeded
                && stored.state == "accepted"
                && stored.epoch == completion.fence.epoch
                && lookup_capture(tx, commit)?.as_ref() == Some(capture),
        )?;
        let revision = capture.revision().ok_or(Rejection::Invalid)?;
        let records = if capture.contract_digest().as_deref() == Some(&invocation.output_contract) {
            let empty = super::capture_order::completed_empty(
                tx,
                &self.deployment.namespace,
                &capture.source,
                flow_core::capture_order::InitialBoundary { revision, commit },
                &capture.window,
            )?;
            require(empty.as_ref() == Some(&receipt))?;
            Vec::new()
        } else {
            let (batch, retained) = Self::select_capture_landing_at(
                tx,
                &self.deployment,
                &capture.source,
                revision,
                commit,
            )?;
            require(batch.capture == *capture && retained == receipt)?;
            batch.materializations
        };
        Ok(Some((receipt, records)))
    }
}

fn ordinary_orders_definition() -> &'static str {
    static PIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PIN.get_or_init(|| flow_model::identity::blob_digest(STOCK_ORDINARY_ORDERS_POLL))
}

fn is_ordinary_orders(id: &InvocationId, definition: &str) -> bool {
    definition == ordinary_orders_definition() || id.stock_ordinary_orders_predecessor().is_some()
}

fn matches_ordinary_orders_position(id: &InvocationId, capture: &EmptyCapture) -> bool {
    id.stock_ordinary_orders_predecessor()
        .is_none_or(|revision| revision == capture.expected_revision)
}

fn ordinary_orders_inputs(inputs: &str, capture: &EmptyCapture) -> bool {
    capture.source == STOCK_ORDERS_STREAM && capture.outcome_digest().as_deref() == Some(inputs)
}

pub(super) fn plan_capture_inputs(
    conn: &Connection,
    namespace: &str,
    request: &flow_model::native_selection::CaptureSelectionRequest<'_>,
) -> Result<flow_model::native_selection::CaptureSelection> {
    require(request.is_valid())?;
    let page = capture_batches(
        conn,
        namespace,
        request.source,
        request.cut,
        request.after,
        request.limit,
    )?;
    flow_model::native_selection::CaptureSelection::from_page(namespace, request, page)
        .map_err(CommandError::Selection)
}

pub(super) fn capture_batches(
    conn: &Connection,
    namespace: &str,
    source: &str,
    cut: i64,
    after: i64,
    limit: u32,
) -> Result<CaptureBatchPage> {
    require(valid_key(source) && CaptureBatchPage::valid_range(cut, after, limit))?;
    // Accepted history is append-only; validating the cut before this
    // bounded query cannot admit a later revision into the page.
    require(cut <= read_checkpoint(conn, source)?.revision)?;
    let mut query = conn.prepare("SELECT c.revision,c.cursor,c.window,c.schema,c.commit_id,c.batch_digest,a.bundle,a.digest,a.succeeded
            FROM source_capture c JOIN accepted a USING (commit_id)
            WHERE c.source = ?1 AND c.revision > ?2 AND c.revision <= ?3 AND c.batch_digest IS NOT NULL
            ORDER BY c.revision LIMIT ?4")?;
    let mut rows = query.query(params![source, after, cut, limit + 1])?;
    let mut batches = Vec::new();
    while let Some(row) = rows.next()? {
        let capture = EmptyCapture {
            source: source.into(),
            expected_revision: row.get::<_, i64>(0)? - 1,
            next_cursor: row.get(1)?,
            window: row.get(2)?,
            schema: row.get(3)?,
        };
        let commit: String = row.get(4)?;
        let digest: String = row.get(5)?;
        let outcome: String = row.get(7)?;
        let bytes: Vec<u8> = row.get(6)?;
        let bundle =
            super::bundle::decode_retained_bundle(&bytes, row.get(8)?, &digest, namespace)?;
        if !valid_key(&commit)
            || capture.batch_outcome_digest(&digest).as_deref() != Some(&outcome)
            || super::materialization::local_outputs(&bundle).is_none()
        {
            return Err(CommandError::Format);
        }
        let materializations = NativeMaterialization::from_accepted_bundle(&commit, &bundle);
        batches.push(AcceptedCaptureBatch {
            commit,
            capture,
            materializations,
        });
    }
    Ok(CaptureBatchPage::from_rows(cut, limit, batches))
}

pub(super) fn read_checkpoint(tx: &Connection, source: &str) -> Result<Checkpoint> {
    let row: Option<(i64, String)> = tx
        .query_row(
            "SELECT revision, cursor FROM source_capture
        WHERE source = ?1 ORDER BY revision DESC LIMIT 1",
            [source],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match row {
        None => Ok(Checkpoint::default()),
        Some((revision, cursor)) if revision > 0 && valid_digest(&cursor) => Ok(Checkpoint {
            revision,
            cursor: Some(cursor),
        }),
        _ => Err(CommandError::Format),
    }
}

pub(super) fn lookup_capture(tx: &Connection, commit: &str) -> Result<Option<EmptyCapture>> {
    let capture = tx.query_row("SELECT source, revision - 1, cursor, window, schema FROM source_capture WHERE commit_id = ?1", [commit], |r| {
        Ok(EmptyCapture { source: r.get(0)?, expected_revision: r.get(1)?, next_cursor: r.get(2)?, window: r.get(3)?, schema: r.get(4)? })
    }).optional()?;
    if capture
        .as_ref()
        .is_some_and(|value| value.revision().is_none())
    {
        return Err(CommandError::Format);
    }
    Ok(capture)
}

pub(super) fn read_contract(tx: &Connection, id: &InvocationId) -> Result<Option<String>> {
    Ok(tx.query_row(
        "SELECT capture_contract FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

pub(super) fn scheduled_empty_output_pin() -> &'static str {
    static PIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PIN.get_or_init(|| {
        flow_model::identity::blob_digest(b"rustflow/scheduled-empty-capture-output/v1")
    })
}

pub(super) fn scheduled_empty_contract(output_contract: &str) -> bool {
    output_contract == scheduled_empty_output_pin()
}

pub(super) fn scheduled_batch_definition() -> &'static str {
    static PIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PIN.get_or_init(|| {
        flow_model::identity::blob_digest(b"rustflow/scheduled-orders-batch-reader/v1")
    })
}

pub(super) fn validate_advance(
    tx: &Connection,
    completion: &Completion,
    capture: Option<&EmptyCapture>,
    batch: Option<&str>,
) -> Result<()> {
    let id = &completion.fence.invocation;
    let (output, pinned, definition, inputs): (String, Option<String>, String, String) = tx.query_row(
        "SELECT output_contract, capture_contract, definition, inputs FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let scheduled_empty = scheduled_empty_contract(&output);
    let scheduled_batch = definition == scheduled_batch_definition();
    #[cfg(target_os = "linux")]
    let sealed_json = definition == super::trigger::catalog::scheduled_sealed_json::definition();
    #[cfg(not(target_os = "linux"))]
    let sealed_json = false;
    let scheduled_batch = scheduled_batch || (!scheduled_empty && sealed_json);
    let ordinary_orders = is_ordinary_orders(id, &definition);
    let Some(capture) = capture else {
        if scheduled_empty
            || scheduled_batch
            || ((ordinary_orders || pinned.is_some())
                && completion.status == OutcomeStatus::Succeeded)
        {
            return Err(Rejection::Conflict.into());
        }
        return Ok(());
    };
    // A worker continuation checkpoint is not a source capture contract.
    if super::worker_checkpoint::has_pin(tx, id)? {
        return Err(Rejection::Conflict.into());
    }
    let expected = capture.contract_digest().ok_or(Rejection::Invalid)?;
    let matches_route = match (scheduled_empty, pinned.as_deref(), batch) {
        (true, None, None) => {
            completion.status == OutcomeStatus::Succeeded
                && capture.outcome_digest().as_deref() == Some(completion.outcome.as_str())
        }
        (false, Some(pin), Some(_)) => pin == expected,
        (false, None, None) => !scheduled_batch && output == expected,
        _ => false,
    };
    if !matches_route {
        return Err(Rejection::Conflict.into());
    }
    let declared_json = capture
        .source
        .starts_with(super::capture_order::SEALED_JSON_SOURCE_PREFIX);
    if declared_json || sealed_json {
        require(
            completion.commit == format!("{}:accepted", id.run) && completion.fence.epoch == 1,
        )?;
        if !sealed_json {
            require(
                super::capture_order::sealed_json_capture_invocation(
                    &capture.source,
                    capture.expected_revision,
                )
                .as_ref()
                    == Some(id)
                    && definition == capture.window
                    && capture.outcome_digest().as_deref() == Some(inputs.as_str())
                    && !scheduled_empty
                    && !scheduled_batch,
            )?;
        }
    }
    if ordinary_orders {
        require(
            matches_ordinary_orders_position(id, capture)
                && ordinary_orders_inputs(&inputs, capture),
        )?;
    }
    let head = read_checkpoint(tx, &capture.source)?;
    if head.revision != capture.expected_revision {
        return Err(Rejection::Stale.into());
    }
    if scheduled_empty || scheduled_batch {
        #[cfg(target_os = "linux")]
        {
            let task = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
            if (scheduled_batch
                && (completion.status != OutcomeStatus::Succeeded
                    || batch
                        .and_then(|digest| capture.batch_outcome_digest(digest))
                        .as_deref()
                        != Some(completion.outcome.as_str())))
                || !super::trigger::matches_capture_completion(
                    tx,
                    &task.invocation,
                    &completion.fence.deployment,
                    &head,
                    &completion.outcome,
                )?
            {
                return Err(Rejection::Conflict.into());
            }
        }
        #[cfg(not(target_os = "linux"))]
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn record_advance(
    tx: &Connection,
    commit: &str,
    capture: &EmptyCapture,
    batch: Option<&str>,
) -> Result<()> {
    let revision = capture.revision().ok_or(Rejection::Invalid)?;
    tx.execute(
        "INSERT INTO source_capture (source, revision, commit_id, cursor, window, schema, batch_digest)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            capture.source,
            revision,
            commit,
            capture.next_cursor,
            capture.window,
            capture.schema,
            batch,
        ],
    )?;
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn record_landing_clock(tx: &Connection, commit: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO capture_landing_clock (commit_id, accepted_ms) VALUES (?1, ?2)",
        params![commit, now(tx)?],
    )?;
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_landing_clocks(conn: &Connection) -> Result<()> {
    let bad: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM source_capture c LEFT JOIN capture_landing_clock t
             USING (commit_id) WHERE (c.batch_digest IS NULL) != (t.commit_id IS NULL)
             UNION ALL SELECT 1 FROM capture_landing_clock t LEFT JOIN source_capture c
             USING (commit_id) WHERE c.commit_id IS NULL)",
        [],
        |row| row.get(0),
    )?;
    if bad {
        return Err(CommandError::Format);
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
