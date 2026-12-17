//! Read-only verification of a fixed inbox's, or the stock PostgreSQL
//! destination's, original terminal delivery.

use super::*;
use flow_model::native_consumption::{
    ConsumptionReconciliationHistory, ProtectedConsumptionReconciliation, ReconcileConsumption,
};
use flow_runtime::{
    destination_inbox::InboxRecovery,
    protected_consumption::{
        DestinationLookup, DestinationReconciliation, HeldLookup, lookup_held,
        protected_consumption_commit, reconcile_held,
    },
};

/// Where the original receipt is looked up: the local inbox file, or the
/// stock PostgreSQL destination through its separate read-only lookup role.
pub(super) enum Source<'a> {
    Inbox(&'a str),
    RemotePostgres,
}

pub(super) struct Selector<'a> {
    source: Source<'a>,
    attempt: &'a str,
    generation: i64,
    uid: u32,
    orders: Option<orders::Selection<'a>>,
}

impl<'a> Selector<'a> {
    pub(super) fn new(
        source: Source<'a>,
        attempt: &'a str,
        generation: &str,
        uid: u32,
        orders: Option<orders::Selection<'a>>,
    ) -> Result<Self> {
        let generation = generation.parse().map_err(|_| Error::InboxConfig)?;
        if generation <= 0 || !flow_model::native_task::valid_key(attempt) {
            return Err(Error::InboxConfig);
        }
        Ok(Self {
            source,
            attempt,
            generation,
            uid,
            orders,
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
    let path = match selector.source {
        Source::Inbox(path) => Path::new(path),
        Source::RemotePostgres => {
            if selector.orders.is_some() {
                return Err(Error::InboxConfig);
            }
            let endpoint =
                super::remote_postgres::Endpoint::from_env(super::remote_postgres::LOOKUP_DSN)?;
            let mut lookup =
                super::remote_postgres::Lookup::new(Some(endpoint), scope, &hold.writes);
            return settle(
                reader,
                &mut writer,
                &mut lookup,
                id,
                scope,
                hold,
                fence,
                actor,
                reason,
            );
        }
    };
    validate_file(path, selector.uid)?;
    let scope_digest = scope.digest();
    let mut inbox = match selector.orders {
        Some(orders) => {
            InboxRecovery::open_orders(path, &scope_digest, hold.writes.clone(), orders)
        }
        None => InboxRecovery::open(path, &scope_digest, hold.writes.clone()),
    }
    .map_err(|_| Error::InboxUnconfirmed)?;
    settle(
        reader,
        &mut writer,
        &mut inbox,
        id,
        scope,
        hold,
        fence,
        actor,
        reason,
    )
}

/// Look up the exact original operation read-only and, only on a verified
/// receipt, record the audited reconciliation of the same held attempt.
#[allow(clippy::too_many_arguments)]
fn settle<D: DestinationLookup + DestinationReconciliation>(
    reader: &PostgresTasks,
    writer: &mut PostgresTasks,
    destination: &mut D,
    id: &InvocationId,
    scope: &ConsumptionScope,
    hold: flow_model::native_hold::HoldDetails,
    fence: Fence,
    actor: StableKey,
    reason: StableKey,
) -> Result<OrderedConsumptionStatus> {
    let authority = reader.deployment();
    let HeldLookup::Confirmed { held, confirmation } = lookup_held(&*writer, destination, id)?
    else {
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
        commit: StableKey::new(&protected_consumption_commit(&fence))
            .map_err(|_| Error::InboxConfig)?,
        confirmation: *confirmation,
    };
    let result = reconcile_held(writer, destination, &request, |candidate| {
        &candidate.authority == authority && candidate.held.hold == hold
    })?;
    if result.receipt.completion.fence != fence {
        return Err(Error::InboxUnconfirmed);
    }
    Ok(OrderedConsumptionStatus::Accepted(result.receipt))
}
