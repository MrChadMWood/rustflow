//! Typed orders declaration and observation for one schedule occurrence.
use super::schedule_profile::EmptyOrders;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    Error,
    native_task::{
        Checkpoint, Completion, EmptyCapture, InvocationId, OutcomeStatus, Receipt, TaskCommands,
    },
};
use flow_runtime::orders_snapshot::{self, STREAM, V1, V2};
use flow_store::native_task::{ScheduledEmptyCapture, SqliteTaskStore};

const INVALID: Error = Error("DAILY_OPERATOR_INVALID_EMPTY_ORDERS");
const UNCONFIRMED: Error = Error("DAILY_OPERATOR_EMPTY_CAPTURE_UNCONFIRMED");

pub(super) struct Prepared {
    predecessor: Checkpoint,
    capture: EmptyCapture,
}

impl EmptyOrders {
    pub(super) fn prepare(&self) -> Result<Prepared, Error> {
        let schema = match self.schema_version {
            1 => orders_snapshot::schema(&V1),
            2 => orders_snapshot::schema(&V2),
            _ => return Err(INVALID),
        };
        let predecessor = Checkpoint {
            revision: self.expected_revision,
            cursor: (self.after != 0).then(|| orders_snapshot::cursor(self.after)),
        };
        let capture = EmptyCapture {
            source: STREAM.into(),
            expected_revision: predecessor.revision,
            next_cursor: orders_snapshot::cursor(self.through),
            window: orders_snapshot::window(self.after, self.through, &self.snapshot_sha256),
            schema,
        };
        Ok(Prepared {
            predecessor,
            capture,
        })
    }

    pub(super) fn verify(&self, prepared: &Prepared) -> Result<(), Error> {
        let poll = orders_snapshot::observe(
            &self.snapshot,
            &self.snapshot_sha256,
            &prepared.predecessor,
            self.after,
            self.through,
        )
        .map_err(|_| INVALID)?;
        if poll.rows.is_some() || poll.capture != prepared.capture {
            return Err(INVALID);
        }
        Ok(())
    }
}

impl Prepared {
    pub(super) fn operands(&self) -> ScheduledEmptyCapture<'_> {
        ScheduledEmptyCapture {
            predecessor: &self.predecessor,
            capture: &self.capture,
        }
    }

    /// Call only on a freshly acknowledged typed admission. Once the claim
    /// is obtained, any unknown return is resolved by exact receipt lookup.
    pub(super) fn finish(
        &self,
        store: &mut SqliteTaskStore,
        id: &InvocationId,
    ) -> Result<Receipt, Error> {
        let worker = store
            .register_worker("local-scheduled-orders")
            .map_err(|_| UNCONFIRMED)?;
        let admission = store
            .claim(id, &worker, 35_000)
            .map_err(|_| UNCONFIRMED)?
            .ok_or(UNCONFIRMED)?;
        let completion = Completion {
            commit: format!("local:{}", admission.fence.attempt),
            fence: admission.fence,
            status: OutcomeStatus::Succeeded,
            outcome: self.capture.outcome_digest().ok_or(INVALID)?,
        };
        store
            .complete_empty_capture(&completion, &self.capture)
            .map_err(|_| UNCONFIRMED)
    }

    pub(super) fn resolve(
        &self,
        store: &SqliteTaskStore,
        id: &InvocationId,
    ) -> Result<Option<Receipt>, Error> {
        let evidence = store
            .read_catalog_invocation(id)
            .map_err(|_| UNCONFIRMED)?
            .ok_or(UNCONFIRMED)?;
        let Some(receipt) = evidence.accepted else {
            return Ok(None);
        };
        let retained = store
            .read_completed_empty_capture(
                STREAM,
                InitialBoundary {
                    revision: self.capture.revision().ok_or(INVALID)?,
                    commit: &receipt.completion.commit,
                },
                &self.capture.window,
            )
            .map_err(|_| UNCONFIRMED)?;
        if retained.as_ref() != Some(&receipt) {
            return Err(UNCONFIRMED);
        }
        Ok(retained)
    }
}
