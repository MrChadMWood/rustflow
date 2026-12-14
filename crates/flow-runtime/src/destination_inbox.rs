//! Protected adapter for the append-only SQLite materialization inbox.
use crate::protected_consumption::{
    DestinationLookup, DestinationReconciliation, ProtectedDestination,
};
use flow_model::{
    Error,
    native_consumption::{
        ConsumptionConfirmation, ProtectedConsumptionIntent, ReconcileConsumption,
    },
    native_selection::CaptureSelection,
    protected_admission::WriteSet,
};
use flow_store::destination_inbox::{Inbox, orders};
use std::path::Path;

const UNAVAILABLE: Error = Error("DESTINATION_INBOX_UNAVAILABLE");
const UNCONFIRMED: Error = Error("DESTINATION_INBOX_UNCONFIRMED");

/// Deployment-pinned lookup and finality verification. The public constructor
/// opens SQLite read-only and provides no dispatch method.
pub struct InboxRecovery {
    inbox: Inbox,
    writes: WriteSet,
    observed: Option<ProtectedConsumptionIntent>,
    reader_pins: Option<orders::ReaderPins>,
}

impl InboxRecovery {
    pub fn open(path: &Path, scope_digest: &str, writes: WriteSet) -> Result<Self, Error> {
        let inbox = Inbox::open_reader(path, scope_digest, &writes).map_err(|_| UNAVAILABLE)?;
        Ok(Self::new(inbox, writes, None))
    }

    pub fn open_orders(
        path: &Path,
        scope_digest: &str,
        writes: WriteSet,
        selection: orders::Selection<'_>,
    ) -> Result<Self, Error> {
        let inbox = Inbox::open_orders(path, scope_digest, &writes, selection.target, false)
            .map_err(|_| UNAVAILABLE)?;
        Ok(Self::new(inbox, writes, Some(selection.pins.clone())))
    }

    fn new(inbox: Inbox, writes: WriteSet, reader_pins: Option<orders::ReaderPins>) -> Self {
        Self {
            inbox,
            writes,
            observed: None,
            reader_pins,
        }
    }

    fn lookup(&self, intent: &ProtectedConsumptionIntent) -> Option<ConsumptionConfirmation> {
        match &self.reader_pins {
            Some(pins) => self.inbox.lookup_orders(intent, pins),
            None => self.inbox.lookup(intent),
        }
        .ok()
        .flatten()
    }

    fn verify(
        &self,
        intent: &ProtectedConsumptionIntent,
        expected: &ConsumptionConfirmation,
    ) -> Result<(), Error> {
        match self.lookup(intent) {
            Some(actual) if &actual == expected => Ok(()),
            _ => Err(UNCONFIRMED),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn verify_exact_delivery(
        &self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
        expected: &ConsumptionConfirmation,
    ) -> Result<(), Error> {
        if &self.writes != writes || !intent.matches_confirmation(expected) {
            return Err(UNCONFIRMED);
        }
        self.verify(intent, expected)
    }
}

impl DestinationLookup for InboxRecovery {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.observed = None;
        if &self.writes != writes {
            return None;
        }
        let confirmation = self.lookup(intent)?;
        self.observed = Some(intent.clone());
        Some(confirmation)
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        self.verify(self.observed.as_ref().ok_or(UNCONFIRMED)?, confirmation)
    }
}

impl DestinationReconciliation for InboxRecovery {
    fn verify_final_outcome(&mut self, request: &ReconcileConsumption) -> Result<(), Error> {
        if self.writes != request.held.hold.writes {
            return Err(UNCONFIRMED);
        }
        self.verify(&request.held.intent, &request.confirmation)
    }
}

/// Trusted worker adapter; all inbox writes use terminal-operation arbitration.
pub struct InboxWriter(InboxRecovery);

impl InboxWriter {
    pub fn open(path: &Path, scope_digest: &str, writes: WriteSet) -> Result<Self, Error> {
        let inbox = Inbox::open_writer(path, scope_digest, &writes).map_err(|_| UNAVAILABLE)?;
        Ok(Self(InboxRecovery::new(inbox, writes, None)))
    }

    pub(crate) fn open_orders(
        path: &Path,
        scope_digest: &str,
        writes: WriteSet,
        selection: orders::Selection<'_>,
    ) -> Result<Self, Error> {
        let inbox = Inbox::open_orders(path, scope_digest, &writes, selection.target, true)
            .map_err(|_| UNAVAILABLE)?;
        Ok(Self(InboxRecovery::new(
            inbox,
            writes,
            Some(selection.pins.clone()),
        )))
    }

    pub(crate) fn apply_bound(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
        orders: Option<&orders::Batch>,
    ) -> Option<ConsumptionConfirmation> {
        self.0.observed = None;
        if &self.0.writes != writes
            || self.0.reader_pins.as_ref() != orders.map(|batch| &batch.pins)
            || ProtectedConsumptionIntent::for_selection(selection, intent.operation())
                .ok()
                .as_ref()
                != Some(intent)
        {
            return None;
        }
        let confirmation = match orders {
            Some(batch) => self.0.inbox.apply_orders(intent, writes, batch),
            None => self.0.inbox.apply(intent, writes),
        }
        .ok()?;
        self.0.observed = Some(intent.clone());
        Some(confirmation)
    }
}

impl DestinationLookup for InboxWriter {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.0.lookup_original(intent, writes)
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        self.0.verify_confirmation(confirmation)
    }
}

impl ProtectedDestination for InboxWriter {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.apply_bound(intent, selection, writes, None)
    }
}
