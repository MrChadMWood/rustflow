//! Read-only verification of a fixed inbox's original terminal delivery.

use super::*;
use flow_model::native_consumption::{
    ConsumptionReconciliationHistory, ProtectedConsumptionReconciliation, ReconcileConsumption,
};
use flow_runtime::{
    destination_inbox::InboxRecovery,
    protected_consumption::{
        HeldLookup, lookup_held, protected_consumption_commit, reconcile_held,
    },
};

pub(super) struct Selector<'a> {
    path: &'a Path,
    attempt: &'a str,
    generation: i64,
    uid: u32,
    reader_pins: Option<&'a orders::ReaderPins>,
}

impl<'a> Selector<'a> {
    pub(super) fn new(
        path: &'a str,
        attempt: &'a str,
        generation: &str,
        uid: u32,
        reader_pins: Option<&'a orders::ReaderPins>,
    ) -> Result<Self> {
        let generation = generation.parse().map_err(|_| Error::InboxConfig)?;
        if generation <= 0 || !flow_model::native_task::valid_key(attempt) {
            return Err(Error::InboxConfig);
        }
        Ok(Self {
            path: Path::new(path),
            attempt,
            generation,
            uid,
            reader_pins,
        })
    }
}

pub(super) fn original(
    reader: &PostgresTasks,
    endpoint: &SocketEndpoint,
    id: &InvocationId,
    scope: &ConsumptionScope,
    selector: &Selector<'_>,
    settled: OrderedConsumptionStatus,
) -> Result<OrderedConsumptionStatus> {
    let key = |value: &str| StableKey::new(value).map_err(|_| Error::InboxConfig);
    let authority = reader.deployment();
    let actor = key(&format!("local-uid-{}", selector.uid))?;
    let reason = key("verified-original-inbox-effect")?;
    let (hold, fence) = match settled {
        OrderedConsumptionStatus::Accepted(receipt) => {
            // A normal dispatch receipt is not an operator reconciliation.
            let audit = reader
                .lookup_consumption_reconciliation(id)?
                .ok_or(Error::InboxUnconfirmed)?;
            if &audit.authority != authority
                || audit.actor != actor
                || audit.reason != reason
                || audit.original.hold.summary.generation != selector.generation
                || receipt.completion.fence.attempt != selector.attempt
                || receipt.completion.commit
                    != protected_consumption_commit(&receipt.completion.fence)
                || audit.result.receipt != receipt
            {
                return Err(Error::InboxUnconfirmed);
            }
            return Ok(OrderedConsumptionStatus::Accepted(receipt));
        }
        OrderedConsumptionStatus::Held { hold, fence } => (hold, fence),
    };
    if fence.attempt != selector.attempt
        || hold.summary.generation != selector.generation
        || &fence.deployment != authority
    {
        return Err(Error::InboxUnconfirmed);
    }
    let mut writer = PostgresTasks::attach(endpoint.connect(false)?, authority.clone())?;
    writer.check_reconciliation_authority()?;
    validate_file(selector.path, selector.uid)?;
    let scope_digest = scope.digest();
    let mut inbox = match selector.reader_pins {
        Some(pins) => {
            InboxRecovery::open_orders(selector.path, &scope_digest, hold.writes.clone(), pins)
        }
        None => InboxRecovery::open(selector.path, &scope_digest, hold.writes.clone()),
    }
    .map_err(|_| Error::InboxUnconfirmed)?;
    let HeldLookup::Confirmed { held, confirmation } = lookup_held(&writer, &mut inbox, id)? else {
        return Err(Error::InboxUnconfirmed);
    };
    if held.hold != hold || held.intent.scope() != scope {
        return Err(Error::InboxUnconfirmed);
    }
    let request = ReconcileConsumption {
        authority: authority.clone(),
        held: *held,
        actor,
        reason,
        commit: key(&protected_consumption_commit(&fence))?,
        confirmation: *confirmation,
    };
    let result = reconcile_held(&mut writer, &mut inbox, &request, |candidate| {
        &candidate.authority == authority && candidate.held.hold == hold
    })?;
    if result.receipt.completion.fence != fence {
        return Err(Error::InboxUnconfirmed);
    }
    Ok(OrderedConsumptionStatus::Accepted(result.receipt))
}
