//! SQLite-only, immutable deployment scope and ordered gated consumption.
#[cfg(target_os = "linux")]
use super::materialization::local_text_check::capture;
use super::*;
use capture_order::{CompletedEmptyOrder, DenseCalendarOrder, EmptyPredecessorCondition};
use flow_core::capture_order::{
    AcceptancePolicy, AuthorizedOrder, Decision, InitialBoundary, OrderRefusal, Requirement,
    UnsatisfiedAction,
};
use flow_model::{
    native_consumption::{ConsumptionScope, ProtectedConsumptionIntent},
    native_selection::ExactCaptureRequest,
    protected_admission::{ProtectedAdmission, WriteSet},
    result_bundle::CheckSlot,
};
use serde::{Deserialize, Serialize};

mod daily;
pub use daily::{DailyDecision, DailyDisposition, DailyPredecessorPolicy, DailySchedulePoint};
mod sensor;
#[cfg(target_os = "linux")]
pub(super) use sensor::validate_passive_history;
pub use sensor::{
    OrderedCaptureWake, OrderedSensorDecision, OrderedSensorRequest, ordered_sensor_run_id,
};
pub(super) use sensor::{SENSOR_TRIGGER_PREFIX, is_sensor_trigger};
#[cfg(target_os = "linux")]
pub(super) use sensor::{verify_catalog_pass_admission, verify_catalog_sensor_admission};

/// A separately approved exact check slot and acceptance commit for an ordered sensor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderedCapturePass {
    pub slot: CheckSlot,
    pub evaluation_commit: String,
}

impl OrderedCapturePass {
    pub fn is_valid(&self) -> bool {
        super::materialization::version_check_gate::valid_slot(&self.slot)
            && valid_key(&self.evaluation_commit)
    }

    #[cfg(target_os = "linux")]
    fn from_check(check: &PreviewLocalTextCheckBinding) -> Result<Self> {
        let [slot] = check.contract.check_slots() else {
            return Err(CommandError::Format);
        };
        Ok(Self {
            slot: slot.clone(),
            evaluation_commit: check.evaluation_commit.as_str().into(),
        })
    }
}

/// Owner-pinned ordered load declaration, reused by ordinary and sensor admission.
pub struct OrderedCaptureLoad<'a> {
    pub id: &'a InvocationId,
    pub definition: &'a str,
    pub scope: &'a ConsumptionScope,
    pub exact: &'a ExactCaptureRequest,
    pub boundary: OrderedCaptureBoundary<'a>,
    pub writes: &'a WriteSet,
}

/// Exact predecessor convention for an immutable ordered invocation.
pub enum OrderedCaptureBoundary<'a> {
    Initial,
    After(capture_order::CaptureOrderSuffix<'a>),
    /// Start a scope anchored at explicit completed-empty source coverage.
    AfterCompletedEmpty {
        order: &'a CompletedEmptyOrder,
        next: InitialBoundary<'a>,
    },
    /// A strict unit in a dense-calendar scope: the origin (`edge: None`) or
    /// the exact sparse edge, plus explicit coverage of every calendar slot
    /// between the prior nonempty batch and this one.
    Dense {
        calendar: &'a DenseCalendarOrder,
        edge: Option<capture_order::CaptureOrderSuffix<'a>>,
    },
}

impl OrderedCaptureBoundary<'_> {
    /// A declared edge whose named prior does not precede its first batch.
    /// Request-only, so callers classify it before reading or writing.
    pub fn order_refusal(&self) -> Option<OrderRefusal> {
        match self {
            Self::After(edge)
            | Self::Dense {
                edge: Some(edge), ..
            } => OrderRefusal::for_edge(edge.prior, edge.first),
            _ => None,
        }
    }
}

struct OrderedSubmission {
    invocation: Invocation,
    intent: ProtectedConsumptionIntent,
    recipe: Recipe,
    raw: String,
    admission: String,
    encoded_intent: String,
}

impl OrderedSubmission {
    fn pin(&self) -> placement::CompletionPin<'_> {
        placement::CompletionPin::ProtectedConsumption {
            binding: &self.admission,
            contract: &self.invocation.output_contract,
            intent: &self.encoded_intent,
            gated_dispatch: true,
            gated_recipe: Some(&self.raw),
        }
    }
}

fn prepare(
    conn: &Connection,
    namespace: &str,
    load: OrderedCaptureLoad<'_>,
    pass: Option<String>,
) -> Result<OrderedSubmission> {
    prepare_ordered(
        conn,
        namespace,
        load,
        pass,
        AcceptancePolicy::StrictPerBatch,
    )
}

fn prepare_ordered(
    conn: &Connection,
    namespace: &str,
    load: OrderedCaptureLoad<'_>,
    pass: Option<String>,
    acceptance: AcceptancePolicy,
) -> Result<OrderedSubmission> {
    let selection = checkpoint::plan_capture_inputs(conn, namespace, &load.exact.as_request())?;
    let intent = derive_ordered_intent(&selection, load.scope, load.exact, acceptance)?;
    let admission = intent
        .admission(load.writes.clone())
        .map_err(CommandError::Selection)?;
    let mut recipe = Recipe::new(load.exact, load.boundary);
    recipe.pass = pass;
    recipe.atomic_group = acceptance == AcceptancePolicy::AtomicGroupInSourceOrder;
    let raw = recipe.encode()?;
    require(raw.len() <= ExactCaptureRequest::MAX_BYTES)?;
    let invocation = Invocation {
        id: load.id.clone(),
        definition: load.definition.into(),
        inputs: selection.digest().into(),
        output_contract: intent.contract_digest(),
        loss_policy: LossPolicy::Hold,
    };
    Ok(OrderedSubmission {
        invocation,
        encoded_intent: intent.canonical_json(),
        intent,
        recipe,
        raw,
        admission: admission.binding_pin(),
    })
}

#[derive(Serialize, Deserialize)]
struct Pin(i64, String);

impl Pin {
    fn borrowed(&self) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: self.0,
            commit: &self.1,
        }
    }
}

impl From<InitialBoundary<'_>> for Pin {
    fn from(value: InitialBoundary<'_>) -> Self {
        Self(value.revision, value.commit.into())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Recipe {
    exact: String,
    edge: Option<(Pin, Pin)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after_empty: Option<(CompletedEmptyOrder, Pin)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pass: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    atomic_group: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dense: Option<DenseCalendarOrder>,
}

const FORMAT: &str = "rustflow/ordered-gated-capture/v1";

/// A catalog reader may identify the exact initial ordered declaration
/// without interpreting the Definition digest as transform authority.
pub(super) fn initial_catalog_definition(
    conn: &Connection,
    id: &InvocationId,
    exact: &ExactCaptureRequest,
) -> Result<Option<String>> {
    let expected = Recipe::new(exact, OrderedCaptureBoundary::Initial).encode()?;
    if consumption::read_gated_recipe(conn, id)?.as_deref() != Some(expected.as_str())
        || !protected::gated_route(conn, id)?
    {
        return Ok(None);
    }
    let row = read_invocation(conn, id)?.ok_or(CommandError::Format)?;
    Ok(Some(row.invocation.definition))
}

impl Recipe {
    fn new(exact: &ExactCaptureRequest, boundary: OrderedCaptureBoundary<'_>) -> Self {
        Self {
            exact: exact.canonical_json(),
            edge: match boundary {
                OrderedCaptureBoundary::After(edge)
                | OrderedCaptureBoundary::Dense {
                    edge: Some(edge), ..
                } => Some((edge.prior.into(), edge.first.into())),
                _ => None,
            },
            after_empty: match boundary {
                OrderedCaptureBoundary::AfterCompletedEmpty { order, next } => {
                    Some((order.clone(), next.into()))
                }
                _ => None,
            },
            pass: None,
            atomic_group: false,
            dense: match boundary {
                OrderedCaptureBoundary::Dense { calendar, .. } => Some(calendar.clone()),
                _ => None,
            },
        }
    }

    fn encode(&self) -> Result<String> {
        serde_json::to_string(&(FORMAT, self)).map_err(|_| CommandError::Format)
    }

    fn parse(raw: &str) -> Result<Self> {
        if raw.len() > ExactCaptureRequest::MAX_BYTES {
            return Err(CommandError::Format);
        }
        let (format, recipe): (&str, Self) =
            serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
        if format != FORMAT
            || recipe.edge.is_some() && recipe.after_empty.is_some()
            || recipe.atomic_group && recipe.pass.is_some()
            || recipe.dense.is_some()
                && (recipe.after_empty.is_some() || recipe.atomic_group || recipe.pass.is_some())
            || recipe
                .pass
                .as_deref()
                .is_some_and(|pin| !valid_digest(pin) || recipe.after_empty.is_some())
            || recipe.encode()? != raw
        {
            return Err(CommandError::Format);
        }
        Ok(recipe)
    }

    fn acceptance(&self) -> AcceptancePolicy {
        if self.atomic_group {
            AcceptancePolicy::AtomicGroupInSourceOrder
        } else {
            AcceptancePolicy::StrictPerBatch
        }
    }
}

fn derive_intent(
    selection: &flow_model::native_selection::CaptureSelection,
    scope: &ConsumptionScope,
    exact: &ExactCaptureRequest,
) -> Result<ProtectedConsumptionIntent> {
    derive_ordered_intent(selection, scope, exact, AcceptancePolicy::StrictPerBatch)
}

fn derive_ordered_intent(
    selection: &flow_model::native_selection::CaptureSelection,
    scope: &ConsumptionScope,
    exact: &ExactCaptureRequest,
    acceptance: AcceptancePolicy,
) -> Result<ProtectedConsumptionIntent> {
    let Some(inputs) = exact.as_request().exact_inputs else {
        return Err(Rejection::Invalid.into());
    };
    require(selection.scope() == scope)?;
    let operation = ordered_operation(scope, inputs, acceptance)?;
    let intent = ProtectedConsumptionIntent::for_selection(selection, &operation)
        .map_err(CommandError::Selection)?;
    require(intent.inputs() == inputs)?;
    Ok(intent)
}

fn ordered_operation(
    scope: &ConsumptionScope,
    inputs: &[String],
    acceptance: AcceptancePolicy,
) -> Result<String> {
    match (acceptance, inputs) {
        (AcceptancePolicy::StrictPerBatch, [input]) => scope
            .application_digest(input)
            .map_err(CommandError::Selection),
        (AcceptancePolicy::AtomicGroupInSourceOrder, [_, ..]) => {
            capture_order::atomic_group_operation(scope, inputs).ok_or(CommandError::Format)
        }
        _ => Err(Rejection::Invalid.into()),
    }
}

pub(super) fn is_ordered_recipe(raw: &str) -> bool {
    raw.strip_prefix("[\"")
        .and_then(|raw| raw.strip_prefix(FORMAT))
        .is_some_and(|rest| rest.starts_with("\","))
}
struct ScopeBinding {
    source: String,
    policy: String,
    initial: Pin,
}

// The existing scope pin has a 71-byte policy column. Retain strict pins
// byte-for-byte and domain-tag grouped ones at the same width. A request
// still carries the canonical sha256 policy digest, never this storage tag.
const GROUP_POLICY_PREFIX: &str = "group1:";
// Dense-calendar scopes are tagged the same way, so an ordinary sparse
// declaration with the calendar's policy digest cannot bypass the dense gate.
const DENSE_POLICY_PREFIX: &str = "dense1:";

fn stored_policy(policy: &str, acceptance: AcceptancePolicy, dense: bool) -> Option<String> {
    if !valid_digest(policy) {
        return None;
    }
    let hex = policy.strip_prefix("sha256:")?;
    Some(match (acceptance, dense) {
        (AcceptancePolicy::StrictPerBatch, false) => policy.into(),
        (AcceptancePolicy::StrictPerBatch, true) => format!("{DENSE_POLICY_PREFIX}{hex}"),
        (AcceptancePolicy::AtomicGroupInSourceOrder, false) => {
            format!("{GROUP_POLICY_PREFIX}{hex}")
        }
        (AcceptancePolicy::AtomicGroupInSourceOrder, true) => return None,
    })
}

pub(super) fn require_order_read_scope(
    conn: &Connection,
    order: &AuthorizedOrder<'_>,
) -> Result<()> {
    if let Some(active) = binding(conn, order.scope)? {
        let dense = active.policy.starts_with(DENSE_POLICY_PREFIX);
        if dense || active.policy.starts_with(GROUP_POLICY_PREFIX) {
            require(
                active.source == order.source
                    && stored_policy(order.policy, order.acceptance, dense).as_ref()
                        == Some(&active.policy),
            )?;
        }
    }
    Ok(())
}

/// Compose the stock format-80 scope without changing the shared fixture DDL.
#[cfg(target_os = "linux")]
pub(super) fn checked_scope_schema(schema: String) -> Result<String> {
    const ORIGIN: &str = "initial_commit TEXT NOT NULL REFERENCES source_capture (commit_id)\n";
    if schema.matches(ORIGIN).count() != 1 {
        return Err(CommandError::Format);
    }
    Ok(schema.replacen(
        ORIGIN,
        "initial_commit TEXT NOT NULL REFERENCES source_capture (commit_id),
    check_commit TEXT REFERENCES accepted (commit_id),
    check_pin TEXT,
    CHECK ((check_commit IS NULL AND check_pin IS NULL)
        OR (check_commit IS NOT NULL AND check_pin IS NOT NULL AND length(check_pin) = 71))
",
        1,
    ))
}

pub(super) fn present(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM ordered_capture_scope)",
        [],
        |r| r.get(0),
    )?)
}

#[cfg(target_os = "linux")]
fn require_checked_source(
    conn: &Connection,
    source: &str,
    check: &PreviewLocalTextCheckBinding,
) -> Result<()> {
    let capture =
        checkpoint::lookup_capture(conn, &check.subject.commit)?.ok_or(CommandError::Format)?;
    if capture.source != source {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_capture_check_pin(
    conn: &Connection,
    check: Option<&PreviewLocalTextCheckBinding>,
) -> Result<()> {
    let Some(check) = check else {
        if conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM ordered_capture_scope
             WHERE check_commit IS NOT NULL OR check_pin IS NOT NULL)",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(CommandError::Format);
        }
        return Ok(());
    };
    let mut query =
        conn.prepare("SELECT source, check_commit, check_pin FROM ordered_capture_scope LIMIT 3")?;
    let scopes = query
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let Some((source, _, _)) = scopes.first() else {
        return Ok(());
    };
    if scopes.len() > 2 {
        return Err(CommandError::Format);
    }
    let (expected_commit, expected_pin) = capture::accepted_pin(check)?;
    let required_pin = pass_commitment(&expected_pin);
    let evidence_only_allowed = scopes.len() == 1;
    for (scope_source, commit, pin) in &scopes {
        if scope_source != source
            || commit.as_deref() != Some(expected_commit)
            || !matches!(pin.as_deref(), Some(pin) if pin == required_pin || (evidence_only_allowed && pin == expected_pin))
        {
            return Err(CommandError::Format);
        }
    }
    require_checked_source(conn, source, check)
}

// Separate domain from the evidence-only scope. The inner pin already commits
// to the retained evaluator, check contract and exact accepted receipt.
#[cfg(target_os = "linux")]
fn pass_commitment(accepted_pin: &str) -> String {
    flow_model::identity::blob_digest(
        format!("rustflow/ordered-scope-requires-pass/v1\0{accepted_pin}").as_bytes(),
    )
}

/// A second stock evaluation may authorize only the adjacent nonempty
/// successor of the shared exact-PASS origin, in the original two scopes.
#[cfg(target_os = "linux")]
pub(super) fn validate_correction_check(
    tx: &Connection,
    deployment: &Deployment,
    original: &PreviewLocalTextCheckBinding,
    correction: &PreviewLocalTextCheckBinding,
) -> Result<()> {
    require(matches!(
        original.state,
        super::PreviewTextCheckState::Accepted {
            verdict: flow_model::check::Verdict::Pass,
            ..
        }
    ))?;
    let first =
        checkpoint::lookup_capture(tx, &original.subject.commit)?.ok_or(CommandError::Format)?;
    let later =
        checkpoint::lookup_capture(tx, &correction.subject.commit)?.ok_or(CommandError::Format)?;
    let origin = first.revision().ok_or(CommandError::Format)?;
    let cut = later.revision().ok_or(CommandError::Format)?;
    require(cut > origin && first.source == later.source)?;
    let (commit, pin) = capture::accepted_pin(original)?;
    require(tx.query_row(
        "SELECT count(*) = 2 AND coalesce(min(source = ?1 AND initial_revision = ?2
                 AND initial_commit = ?3 AND check_commit IS ?4 AND check_pin IS ?5), 0)
         FROM ordered_capture_scope",
        params![
            first.source,
            origin,
            original.subject.commit,
            commit,
            pass_commitment(&pin)
        ],
        |row| row.get::<_, bool>(0),
    )?)?;
    let page =
        checkpoint::capture_batches(tx, &deployment.namespace, &first.source, cut, origin, 1)?;
    require(
        matches!(page.batches.as_slice(), [batch] if batch.commit == correction.subject.commit
        && batch.materializations.as_slice() == std::slice::from_ref(&correction.subject)),
    )
}

#[cfg(target_os = "linux")]
fn scope_pass(
    tx: &Connection,
    scope: &ConsumptionScope,
    checks: &[PreviewLocalTextCheckBinding],
    edge: Option<&(Pin, Pin)>,
) -> Result<Option<(String, OrderedCapturePass)>> {
    let Some(original) = checks.first() else {
        return Ok(None);
    };
    let stored = tx
        .query_row(
            "SELECT check_pin FROM ordered_capture_scope WHERE scope = ?1",
            [scope.digest()],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    let Some(stored) = stored else {
        return Ok(None);
    };
    let (_, accepted_pin) = capture::accepted_pin(original)?;
    let required_pin = pass_commitment(&accepted_pin);
    if stored != required_pin {
        return Ok(None);
    }
    if let (Some(correction), Some((prior, first))) = (checks.get(1), edge)
        && prior.1 == original.subject.commit
        && first.1 == correction.subject.commit
        && matches!(
            correction.state,
            super::PreviewTextCheckState::Accepted { .. }
        )
    {
        let (_, accepted_pin) = capture::accepted_pin(correction)?;
        return Ok(Some((
            pass_commitment(&accepted_pin),
            OrderedCapturePass::from_check(correction)?,
        )));
    }
    Ok(Some((
        required_pin,
        OrderedCapturePass::from_check(original)?,
    )))
}

fn binding(conn: &Connection, scope: &ConsumptionScope) -> Result<Option<ScopeBinding>> {
    Ok(conn.query_row("SELECT source,policy,initial_revision,initial_commit FROM ordered_capture_scope WHERE scope = ?1",
        [scope.digest()], |r| Ok(ScopeBinding { source: r.get(0)?, policy: r.get(1)?, initial: Pin(r.get(2)?,r.get(3)?) }))
        .optional()?)
}

pub(super) fn applies(conn: &Connection, intent: &ProtectedConsumptionIntent) -> Result<bool> {
    Ok(binding(conn, intent.scope())?.is_some())
}

impl SqliteTaskStore {
    /// Reserve through the shared native transaction. No dispatch grant.
    pub fn reserve_ordered_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            Some(admission),
            Some(&intent.canonical_json()),
            protected::ClaimRoute::OrderedGated,
        )
        .map(|value| value.map(|admission| admission.fence))
    }
    /// Trusted deployment operation, not a worker route. Only provision a
    /// fresh consumption domain before enabling consumption in this file.
    pub fn bind_ordered_capture_scope(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        policy: &str,
        initial: InitialBoundary<'_>,
    ) -> Result<()> {
        self.bind_ordered_scope(
            authority,
            scope,
            source,
            policy,
            initial,
            (AcceptancePolicy::StrictPerBatch, None, None),
        )
    }

    /// Provision an ordinary local scope with a distinct, immutable atomic
    /// group contract. The first external predecessor is source origin.
    pub fn bind_grouped_ordered_capture_scope(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        policy: &str,
        initial: InitialBoundary<'_>,
    ) -> Result<()> {
        self.bind_ordered_scope(
            authority,
            scope,
            source,
            policy,
            initial,
            (AcceptancePolicy::AtomicGroupInSourceOrder, None, None),
        )
    }

    /// Bind the stock ordered sensor scope to one separately approved check.
    /// An accepted FAIL can pin the policy but cannot authorize a wake.
    #[cfg(target_os = "linux")]
    pub fn bind_ordered_capture_scope_with_pass(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        policy: &str,
        initial: InitialBoundary<'_>,
        pass: &OrderedCapturePass,
    ) -> Result<()> {
        require(pass.is_valid() && authority.namespace != local_preview::NAMESPACE)?;
        self.bind_ordered_scope(
            authority,
            scope,
            source,
            policy,
            initial,
            (AcceptancePolicy::StrictPerBatch, None, Some(pass)),
        )
    }

    /// Bind an exact source-window policy to a verified empty origin. This
    /// does not permit skipping any earlier nonempty work in the scope.
    pub fn bind_ordered_scope_after_completed_empty(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        prior: InitialBoundary<'_>,
        order: &CompletedEmptyOrder,
    ) -> Result<()> {
        let policy = order.policy_digest().ok_or(Rejection::Invalid)?;
        self.bind_ordered_scope(
            authority,
            scope,
            source,
            &policy,
            prior,
            (AcceptancePolicy::StrictPerBatch, Some(order), None),
        )
    }

    /// Bind a strict scope to a trusted dense civil calendar. The origin is
    /// the first nonempty source batch and must fall in the calendar's first
    /// slot. Every later strict unit must use `OrderedCaptureBoundary::Dense`.
    pub fn bind_dense_ordered_capture_scope(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        initial: InitialBoundary<'_>,
        calendar: &DenseCalendarOrder,
    ) -> Result<()> {
        let policy = calendar.policy_digest().ok_or(Rejection::Invalid)?;
        self.bind_ordered_scope_with(
            authority,
            scope,
            source,
            &policy,
            initial,
            (AcceptancePolicy::StrictPerBatch, None, None),
            Some(calendar),
        )
    }

    /// Atomic group variant rooted at exact completed-empty source evidence.
    pub fn bind_grouped_ordered_scope_after_completed_empty(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        prior: InitialBoundary<'_>,
        order: &CompletedEmptyOrder,
    ) -> Result<()> {
        let policy = order.policy_digest().ok_or(Rejection::Invalid)?;
        self.bind_ordered_scope(
            authority,
            scope,
            source,
            &policy,
            prior,
            (
                AcceptancePolicy::AtomicGroupInSourceOrder,
                Some(order),
                None,
            ),
        )
    }

    fn bind_ordered_scope(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        policy: &str,
        initial: InitialBoundary<'_>,
        options: (
            AcceptancePolicy,
            Option<&CompletedEmptyOrder>,
            Option<&OrderedCapturePass>,
        ),
    ) -> Result<()> {
        self.bind_ordered_scope_with(authority, scope, source, policy, initial, options, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn bind_ordered_scope_with(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        policy: &str,
        initial: InitialBoundary<'_>,
        (acceptance, empty, pass): (
            AcceptancePolicy,
            Option<&CompletedEmptyOrder>,
            Option<&OrderedCapturePass>,
        ),
        dense: Option<&DenseCalendarOrder>,
    ) -> Result<()> {
        require(dense.is_none() || empty.is_none() && pass.is_none())?;
        let stored_policy =
            stored_policy(policy, acceptance, dense.is_some()).ok_or(Rejection::Invalid)?;
        require(
            valid_key(source)
                && valid_key(initial.commit)
                && (1..=capture_order::MAX_ORIGIN_CUT).contains(&initial.revision)
                && scope.is_in_namespace(&authority.namespace),
        )?;
        self.write(|tx, deployment| {
            if deployment != authority { return Err(Rejection::Stale.into()); }
            #[cfg(not(target_os = "linux"))]
            require(pass.is_none())?;
            #[cfg(target_os = "linux")]
            let check = if deployment.namespace == local_preview::NAMESPACE {
                None
            } else {
                capture::read_bound_check(tx, deployment)?
            };
            #[cfg(target_os = "linux")]
            let checked_pin = check.as_ref().map(|check| -> Result<_> {
                if empty.is_some() || dense.is_some() || acceptance != AcceptancePolicy::StrictPerBatch {
                    return Err(Rejection::Conflict.into());
                }
                require_checked_source(tx, source, check)?;
                let (commit, pin) = capture::accepted_pin(check)?;
                if let Some(pass) = pass {
                    require(*pass == OrderedCapturePass::from_check(check)?)?;
                    return Ok((commit, pass_commitment(&pin)));
                }
                Ok((commit, pin))
            }).transpose()?;
            #[cfg(target_os = "linux")]
            require(pass.is_none() || checked_pin.is_some())?;
            if let Some(empty) = empty
                && capture_order::completed_empty(tx, &deployment.namespace, source, initial, &empty.prior_window)?.is_none()
            {
                return Err(Rejection::Conflict.into());
            }
            if let Some(current) = binding(tx, scope)? {
                #[cfg(target_os = "linux")]
                require(scope_pass(tx, scope, check.as_slice(), None)?.as_ref().map(|(_, pass)| pass) == pass)?;
                return if current.source == source && current.policy == stored_policy && current.initial.borrowed() == initial {
                    Ok(())
                } else { Err(Rejection::Conflict.into()) };
            }
            #[cfg(target_os = "linux")]
            if let Some((_, pin)) = &checked_pin {
                if present(tx)? {
                    // Only join one existing exact-PASS scope, before either
                    // destination has any admission. The existing scope is
                    // never updated and an evidence-only pin cannot be joined.
                    require(pass.is_some() && tx.query_row(
                        "SELECT count(*) = 1 AND coalesce(min(check_pin = ?1), 0)
                         FROM ordered_capture_scope",
                        [pin],
                        |r| r.get::<_, bool>(0),
                    )?)?;
                    super::preview_recovery::require_unstarted_checked_order(tx, deployment)?;
                } else {
                    super::preview_recovery::require_settled_capture_source(tx, deployment)?;
                }
            }
            // Older confirmation-only declarations have no scope pin. Refuse
            // any live or historical consumption instead of guessing coverage.
            if tx.query_row("SELECT EXISTS (SELECT 1 FROM invocation WHERE consumption_contract IS NOT NULL OR combined_plan IS NOT NULL)", [], |r| r.get::<_, bool>(0))? {
                return Err(Rejection::Conflict.into());
            }
            let page = checkpoint::capture_batches(tx, &deployment.namespace, source, initial.revision, 0, 1)?;
            let valid_origin = if empty.is_some() {
                page.batches.is_empty()
            } else {
                matches!(page.batches.as_slice(), [first] if first.capture.revision() == Some(initial.revision)
                    && first.commit == initial.commit
                    && (acceptance == AcceptancePolicy::AtomicGroupInSourceOrder || first.materializations.len() == 1)
                    && dense.is_none_or(|calendar| calendar.slot(&first.capture.window) == Some(0)))
            };
            if !valid_origin {
                return Err(Rejection::Conflict.into());
            }
            let order = AuthorizedOrder { namespace: &deployment.namespace, scope, source, policy,
                cut: initial.revision, initial: Some(initial), acceptance,
                on_unsatisfied: UnsatisfiedAction::WaitForRepair };
            capture_order::read_window(tx, &order, None, 0)?;
            #[cfg(target_os = "linux")]
            if let Some((check_commit, check_pin)) = checked_pin {
                tx.execute(
                    "INSERT INTO ordered_capture_scope
                     (scope, source, policy, initial_revision, initial_commit, check_commit, check_pin)
                     VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![scope.digest(), source, stored_policy, initial.revision, initial.commit, check_commit, check_pin],
                )?;
                return Ok(());
            }
            tx.execute(
                "INSERT INTO ordered_capture_scope (scope, source, policy, initial_revision, initial_commit)
                 VALUES (?1,?2,?3,?4,?5)",
                params![scope.digest(), source, stored_policy, initial.revision, initial.commit],
            )?;
            Ok(())
        })
    }

    /// Register one exact input using the existing gated recipe and reservation
    /// protocol. The trusted caller supplies scope and complete destination writes.
    pub fn submit_ordered_gated_consumption(
        &mut self,
        id: InvocationId,
        definition: String,
        scope: &ConsumptionScope,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        writes: &WriteSet,
    ) -> Result<()> {
        self.submit_local_ordered(
            OrderedCaptureLoad {
                id: &id,
                definition: &definition,
                scope,
                exact,
                boundary,
                writes,
            },
            AcceptancePolicy::StrictPerBatch,
        )
        .map(|_| ())
    }

    /// Declare one exact contiguous group in source order. Its destination
    /// must atomically apply the entire ordered intent and attest that same
    /// list. The returned intent is a pin, not a reservation or dispatch grant.
    pub fn submit_grouped_ordered_gated_consumption(
        &mut self,
        load: OrderedCaptureLoad<'_>,
    ) -> Result<ProtectedConsumptionIntent> {
        self.submit_local_ordered(load, AcceptancePolicy::AtomicGroupInSourceOrder)
    }

    fn submit_local_ordered(
        &mut self,
        load: OrderedCaptureLoad<'_>,
        acceptance: AcceptancePolicy,
    ) -> Result<ProtectedConsumptionIntent> {
        let (scope, exact, writes) = (load.scope, load.exact, load.writes);
        if let Some(refusal) = load.boundary.order_refusal() {
            return Err(CommandError::OrderRefused(refusal));
        }
        let prepared = prepare_ordered(
            &self.conn,
            &self.deployment.namespace,
            load,
            None,
            acceptance,
        )?;
        let submit = Self::prepare_bound_submission(
            &prepared.invocation,
            None,
            &[],
            Some(writes),
            None,
            Some(prepared.pin()),
        )?;
        self.write(|tx, deployment| {
            let active = self::binding(tx, scope)?.ok_or(Rejection::Conflict)?;
            #[cfg(target_os = "linux")]
            {
                let checked = capture::read_bound_check(tx, deployment)?;
                require(scope_pass(tx, scope, checked.as_slice(), None)?.is_none())?;
            }
            check(
                tx,
                &deployment.namespace,
                &active,
                &prepared.intent,
                exact,
                &prepared.recipe,
            )?;
            submit(tx, deployment)
        })?;
        Ok(prepared.intent)
    }

    /// Match the exact trusted declaration without replaying submission. False
    /// means the invocation is absent. No readiness or execution authority.
    #[allow(clippy::too_many_arguments)]
    pub fn matches_ordered_gated_consumption(
        &self,
        deployment: &Deployment,
        id: &InvocationId,
        definition: &str,
        scope: &ConsumptionScope,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        first: InitialBoundary<'_>,
        writes: &WriteSet,
    ) -> Result<bool> {
        require(
            id.is_valid()
                && valid_digest(definition)
                && valid_key(first.commit)
                && first.revision > 0,
        )?;
        if deployment != &self.deployment
            || !scope.is_in_namespace(&deployment.namespace)
            || writes.namespace().as_str() != deployment.namespace
            || writes.scopes().is_empty()
        {
            return Err(Rejection::Conflict.into());
        }
        if let Some(refusal) = boundary.order_refusal() {
            return Err(CommandError::OrderRefused(refusal));
        }
        let expected = Recipe::new(exact, boundary);
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        let Some(stored) = read_invocation(&tx, id)? else {
            return Ok(false);
        };
        let raw = consumption::read_gated_recipe(&tx, id)?.ok_or(Rejection::Conflict)?;
        let recipe = Recipe::parse(&raw)?;
        #[cfg(target_os = "linux")]
        let expected = {
            let checked = capture::read_bound_checks(&tx, deployment)?;
            Recipe {
                pass: scope_pass(&tx, scope, &checked, expected.edge.as_ref())?
                    .map(|(digest, _)| digest),
                ..expected
            }
        };
        if raw != expected.encode()?
            || stored.invocation.definition != definition
            || stored.invocation.loss_policy != LossPolicy::Hold
            || !protected::gated_route(&tx, id)?
            || once::route(&tx, id)?
            || !write_scope::matches_declaration(&tx, id, Some(writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        let active = binding(&tx, scope)?.ok_or(Rejection::Conflict)?;
        let selection =
            checkpoint::plan_capture_inputs(&tx, &deployment.namespace, &exact.as_request())?;
        if !matches!(selection.batches(), [selected] if selected.batch.capture.revision() == Some(first.revision)
            && selected.batch.commit == first.commit && selected.batch.materializations.len() == 1)
        {
            return Err(Rejection::Conflict.into());
        }
        let expected_intent = derive_intent(&selection, scope, exact)?;
        let (retained, _) = consumption::read_intent_pins(&tx, id, &deployment.namespace)?
            .ok_or(CommandError::Format)?;
        if retained != expected_intent {
            return Err(Rejection::Conflict.into());
        }
        // The immutable edge and coverage must match, even if the predecessor
        // is not confirmed yet. Recovery is not a readiness check.
        check(
            &tx,
            &deployment.namespace,
            &active,
            &retained,
            exact,
            &recipe,
        )?;
        tx.commit()?;
        Ok(true)
    }
}

pub(super) fn allowed(
    conn: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
    intent: &ProtectedConsumptionIntent,
    ordered_route: bool,
) -> Result<bool> {
    let active = binding(conn, intent.scope())?;
    let Some(raw) = consumption::read_gated_recipe(conn, id)? else {
        return Ok(active.is_none() && !ordered_route);
    };
    // Valid unqualified recipes are not corrupt; they are simply ineligible.
    if ExactCaptureRequest::parse_retained(&raw).is_ok() {
        return Ok(active.is_none() && !ordered_route);
    }
    let active = active.ok_or(CommandError::Format)?;
    if !ordered_route {
        return Ok(false);
    }
    let recipe = Recipe::parse(&raw)?;
    let exact =
        ExactCaptureRequest::parse_retained(&recipe.exact).map_err(|_| CommandError::Format)?;
    #[cfg(target_os = "linux")]
    if !verify_recipe_pass(conn, deployment, intent, &recipe)? {
        return Ok(false);
    }
    #[cfg(not(target_os = "linux"))]
    require(recipe.pass.is_none())?;
    // A retained recipe was classified at declaration; a claim-time order
    // failure keeps its generic conflict.
    check(
        conn,
        &deployment.namespace,
        &active,
        intent,
        &exact,
        &recipe,
    )
    .map_err(|error| match error {
        CommandError::OrderRefused(_) => Rejection::Conflict.into(),
        other => other,
    })
}

#[cfg(target_os = "linux")]
pub(super) fn verify_dispatch_binding(
    conn: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<bool> {
    if let Some(raw) = consumption::read_gated_recipe(conn, id)?
        && is_ordered_recipe(&raw)
    {
        let (intent, _) = consumption::read_intent_pins(conn, id, &deployment.namespace)?
            .ok_or(CommandError::Format)?;
        let active = binding(conn, intent.scope())?.ok_or(CommandError::Format)?;
        let recipe = Recipe::parse(&raw)?;
        require(verify_recipe_pass(conn, deployment, &intent, &recipe)?)?;
        if recipe.atomic_group {
            let exact = ExactCaptureRequest::parse_retained(&recipe.exact)
                .map_err(|_| CommandError::Format)?;
            require(check(
                conn,
                &deployment.namespace,
                &active,
                &intent,
                &exact,
                &recipe,
            )?)?;
            // Reconciliation must have the original authorization, too.
            return Ok(true);
        }
        return Ok(recipe.pass.is_some());
    }
    Ok(false)
}

#[cfg(target_os = "linux")]
fn verify_recipe_pass(
    tx: &Connection,
    deployment: &Deployment,
    intent: &ProtectedConsumptionIntent,
    recipe: &Recipe,
) -> Result<bool> {
    let checked = capture::read_bound_checks(tx, deployment)?;
    let required = scope_pass(tx, intent.scope(), &checked, recipe.edge.as_ref())?;
    matches_recipe_pass(tx, deployment, intent, recipe, required.as_ref())
}

#[cfg(target_os = "linux")]
fn matches_recipe_pass(
    tx: &Connection,
    deployment: &Deployment,
    intent: &ProtectedConsumptionIntent,
    recipe: &Recipe,
    required: Option<&(String, OrderedCapturePass)>,
) -> Result<bool> {
    require(recipe.pass.as_deref() == required.map(|(digest, _)| digest.as_str()))?;
    let Some((_, pass)) = required else {
        return Ok(true);
    };
    let exact =
        ExactCaptureRequest::parse_retained(&recipe.exact).map_err(|_| CommandError::Format)?;
    let selection =
        checkpoint::plan_capture_inputs(tx, &deployment.namespace, &exact.as_request())?;
    let [selected] = selection.batches() else {
        return Err(CommandError::Format);
    };
    require(&derive_intent(&selection, intent.scope(), &exact)? == intent)?;
    super::materialization::version_check_gate::capture_passes(
        tx,
        deployment,
        &selected.batch,
        &pass.slot,
        &pass.evaluation_commit,
    )
}
fn check(
    conn: &Connection,
    namespace: &str,
    active: &ScopeBinding,
    intent: &ProtectedConsumptionIntent,
    exact: &ExactCaptureRequest,
    recipe: &Recipe,
) -> Result<bool> {
    let request = exact.as_request();
    let Some(inputs) = request.exact_inputs else {
        return Err(Rejection::Conflict.into());
    };
    let acceptance = recipe.acceptance();
    // A scope never switches contracts. Classified first, before any write.
    if active.policy.starts_with(GROUP_POLICY_PREFIX)
        != (acceptance == AcceptancePolicy::AtomicGroupInSourceOrder)
    {
        return Err(CommandError::OrderRefused(OrderRefusal::ContractMismatch));
    }
    if intent.inputs() != inputs
        || ordered_operation(intent.scope(), inputs, acceptance)? != intent.operation()
        || request.source != active.source
        || stored_policy(request.policy, acceptance, recipe.dense.is_some()).as_ref()
            != Some(&active.policy)
        || recipe
            .dense
            .as_ref()
            .is_some_and(|calendar| calendar.policy_digest().as_deref() != Some(request.policy))
    {
        return Err(Rejection::Conflict.into());
    }
    let initial = if let Some((empty, next)) = &recipe.after_empty {
        if empty.policy_digest().as_deref() != Some(request.policy)
            || active.initial.0.checked_add(1) != Some(next.0)
            || capture_order::completed_empty(
                conn,
                namespace,
                &active.source,
                active.initial.borrowed(),
                &empty.prior_window,
            )?
            .is_none()
        {
            return Err(Rejection::Conflict.into());
        }
        next.borrowed()
    } else {
        active.initial.borrowed()
    };
    let order = AuthorizedOrder {
        namespace,
        scope: intent.scope(),
        source: &active.source,
        policy: request.policy,
        cut: request.cut,
        initial: Some(initial),
        acceptance,
        on_unsatisfied: UnsatisfiedAction::WaitForRepair,
    };
    let suffix = recipe
        .edge
        .as_ref()
        .map(|(prior, first)| capture_order::CaptureOrderSuffix {
            prior: prior.borrowed(),
            first: first.borrowed(),
        });
    if let Some(refusal) = suffix.and_then(|edge| OrderRefusal::for_edge(edge.prior, edge.first)) {
        return Err(CommandError::OrderRefused(refusal));
    }
    let after =
        capture_order::coverage_after(order.cut, suffix).map_err(CommandError::Selection)?;
    let classify = |error: CommandError| match error {
        CommandError::Selection(reason) => OrderRefusal::for_plan_error(reason, suffix.is_some())
            .map_or(CommandError::Selection(reason), CommandError::OrderRefused),
        other => other,
    };
    let read = capture_order::read_window(conn, &order, suffix, after).map_err(classify)?;
    let plan = read.plan(&order, exact).map_err(|error| {
        OrderRefusal::for_plan_error(error, suffix.is_some())
            .map_or(CommandError::Selection(error), CommandError::OrderRefused)
    })?;
    let [unit] = plan.units.as_slice() else {
        return Err(Rejection::Conflict.into());
    };
    if plan.proposed_selection == intent.selection_digest()
        && let Some(refusal) =
            OrderRefusal::for_requirement(&unit.requirement, suffix.map(|edge| edge.prior.commit))
    {
        return Err(CommandError::OrderRefused(refusal));
    }
    if plan.proposed_selection != intent.selection_digest()
        || !match (&unit.requirement, suffix) {
            (Requirement::DeclaredSourceOrigin(_), None) => true,
            (Requirement::PriorBatch { batch, .. }, Some(edge)) => {
                batch.commit == edge.prior.commit
                    && (recipe.atomic_group || batch.materializations.len() == 1)
            }
            _ => false,
        }
    {
        return Err(Rejection::Conflict.into());
    }
    if let Some((empty, _)) = &recipe.after_empty {
        let Some(next) = unit.apply_in_order.first() else {
            return Err(Rejection::Conflict.into());
        };
        if next.capture.window != empty.next_window {
            return Err(Rejection::Conflict.into());
        }
        // The exact preceding source coordinate succeeded. It emitted no
        // materializations, so a required-materialization policy still waits.
        if empty.condition == EmptyPredecessorCondition::Materialization {
            return Ok(false);
        }
    }
    if let Some(calendar) = &recipe.dense
        && !dense_covered(conn, namespace, &active.source, calendar, unit)?
    {
        return Ok(false);
    }
    Ok(unit.decision == Decision::PredecessorSatisfied)
}

/// The sparse edge names the prior nonempty batch; the dense calendar also
/// needs explicit coverage of each slot strictly between the two batches.
/// A missing, nonempty or unaccepted slot waits. An unknown or out-of-order
/// window is a declaration error.
fn dense_covered(
    conn: &Connection,
    namespace: &str,
    source: &str,
    calendar: &DenseCalendarOrder,
    unit: &flow_core::capture_order::AcceptanceUnit<'_>,
) -> Result<bool> {
    let [next] = unit.apply_in_order.as_slice() else {
        return Err(Rejection::Conflict.into());
    };
    let slot = calendar
        .slot(&next.capture.window)
        .ok_or(Rejection::Conflict)?;
    let (prior, from) = match &unit.requirement {
        Requirement::DeclaredSourceOrigin(_) if slot == 0 => return Ok(true),
        Requirement::PriorBatch { batch, .. } => {
            let from = calendar
                .slot(&batch.capture.window)
                .filter(|from| *from < slot)
                .ok_or(Rejection::Conflict)?;
            let revision = batch.capture.revision().ok_or(CommandError::Format)?;
            ((revision, batch.commit.as_str()), from)
        }
        _ => return Err(Rejection::Conflict.into()),
    };
    let prior = InitialBoundary {
        revision: prior.0,
        commit: prior.1,
    };
    for window in &calendar.windows[from + 1..slot] {
        if !capture_order::dense_slot_covered(conn, namespace, source, prior, window)? {
            return Ok(false);
        }
    }
    Ok(true)
}
