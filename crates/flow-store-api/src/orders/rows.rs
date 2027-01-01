//! Ordering rows and vocabularies: streams, their units and
//! operator marks, which units an invocation occupies, and guard 9's
//! retained decisions.
//!
//! The engine's ordering model is in `crates/flow-engine/ARCHITECTURE.md`
//! (guard 9). Unit
//! rows store facts, never verdicts: the successor's gate interprets them.

use crate::rows::vocabulary;
use crate::{CheckResultRow, InvocationState, MaterializationRow};

vocabulary! {
    /// What an accepted success (or an operator mark) established about a
    /// unit. `Covered`, `Changed` and `Consumed` are reserved and not yet
    /// written; `Seeded` and `Passed` are written by marks and satisfy any
    /// requirement.
    OrderFact {
        Changed => "changed",
        Checked => "checked",
        Consumed => "consumed",
        Covered => "covered",
        Materialized => "materialized",
        Passed => "passed",
        Seeded => "seeded",
        Succeeded => "succeeded",
    }
}

vocabulary! {
    /// An operator mark: set a stream's start boundary, or pass one unit.
    OrderMarkAction {
        Pass => "pass",
        Start => "start",
    }
}

vocabulary! {
    /// What guard 9 retained for one dispatch: an admission, or a
    /// settlement as `skipped` or `upstream_failed`. A wait writes nothing.
    OrderDecisionKind {
        Admitted => "admitted",
        Failed => "failed",
        Skipped => "skipped",
    }
}

/// Canonical spelling of a fact set: a sorted, duplicate-free JSON array of
/// fact names (`[]` when none).
pub fn facts_text(facts: &[OrderFact]) -> String {
    let mut names: Vec<&str> = facts.iter().map(|fact| fact.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    let quoted: Vec<String> = names.iter().map(|name| format!("\"{name}\"")).collect();
    format!("[{}]", quoted.join(","))
}

/// The facts of [`facts_text`], or `None` for any other text.
pub fn parse_facts(text: &str) -> Option<Vec<OrderFact>> {
    let inner = text.strip_prefix('[')?.strip_suffix(']')?;
    let facts = if inner.is_empty() {
        Vec::new()
    } else {
        inner
            .split(',')
            .map(|name| OrderFact::parse(name.strip_prefix('"')?.strip_suffix('"')?))
            .collect::<Option<Vec<_>>>()?
    };
    (facts_text(&facts) == text).then_some(facts)
}

/// A named chain of units. `start` is the boundary below which a
/// predecessor is satisfied; none admits nothing. Never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderStreamRow {
    pub stream: String,
    pub start: Option<String>,
    pub revision: i64,
    pub created_at_ms: i64,
    pub changed_at_ms: i64,
}

/// One position of a stream with the facts of the latest accepted success
/// that owns it. `commit`, `run`, `task` and `accepted_at_ms` are present
/// together. Never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderUnitRow {
    pub stream: String,
    /// Byte-ordered position.
    pub position: String,
    /// Display label.
    pub label: String,
    pub revision: i64,
    /// Sorted, duplicate-free.
    pub facts: Vec<OrderFact>,
    /// The facts came from one success of a grouped unit.
    pub grouped: bool,
    pub commit: Option<String>,
    pub run: Option<String>,
    pub task: Option<String>,
    pub accepted_at_ms: Option<i64>,
    pub changed_at_ms: i64,
}

/// One operator mark. `position` is `""` for a start; `value` is the start
/// position, absent for a pass. Never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderMarkRow {
    pub stream: String,
    pub position: String,
    pub action: OrderMarkAction,
    pub value: Option<String>,
    pub actor: String,
    pub explanation: String,
    pub record_digest: String,
    pub at_ms: i64,
}

/// One unit an invocation occupies, resolved at submission. Immutable;
/// deleted with its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderMemberRow {
    pub run: String,
    pub task: String,
    pub stream: String,
    pub position: String,
}

/// An invocation that occupies a unit and is not terminal
/// ([`crate::Tx::load_order_occupants`]): its member row and what of its
/// invocation an operator reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderOccupant {
    pub member: OrderMemberRow,
    pub state: InvocationState,
    pub epoch: i64,
    pub not_before_ms: i64,
    /// The invocation's stored gate (`invocation.gate`).
    pub gate: String,
}

/// Guard 9's retained decision for one dispatch: the gate tree with its
/// evidence, at the cut it read. `epoch` is the invocation's epoch after
/// the transition. Immutable; deleted with its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderDecisionRow {
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub kind: OrderDecisionKind,
    /// Canonical JSON, at most [`MAX_GATE_DECISION`] bytes.
    pub gates: String,
    pub cut_ms: i64,
    pub decided_at_ms: i64,
}

/// The longest `order_decision.gates`.
pub const MAX_GATE_DECISION: usize = 4096;

/// Which unit of a stream a gate leaf asks about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnitLookup {
    /// Exactly this position (relation `previous`: the engine computed it).
    At(String),
    /// The nearest earlier unit that has a row (relation `recorded`).
    Before(String),
}

/// One stream leaf of a gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamLeaf {
    pub stream: String,
    pub unit: UnitLookup,
}

/// One asset leaf of a gate: the slice's current record. `partition` is
/// `None` for the whole asset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetLeaf {
    pub asset: String,
    pub partition: Option<String>,
}

/// What [`crate::Tx::load_gate`] is asked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GateQuery {
    pub streams: Vec<StreamLeaf>,
    pub assets: Vec<AssetLeaf>,
}

/// What one stream leaf reads, in one statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamStanding {
    pub stream: Option<OrderStreamRow>,
    /// The unit asked about, when it has a row.
    pub unit: Option<OrderUnitRow>,
    /// Invocations occupying that unit (`order_member`), per state, in
    /// `InvocationState::ALL` order, positive counts only. For [`UnitLookup::At`]
    /// without a unit row, the occupants of that position.
    pub occupancy: Vec<(InvocationState, i64)>,
}

/// What one asset leaf reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AssetStanding {
    /// The newest record of the slice by `(accepted_at_ms, commit)`.
    pub materialization: Option<MaterializationRow>,
    /// Every check result of that record's commit over the slice, by name.
    pub checks: Vec<CheckResultRow>,
    /// An active (`reserved` or `held`) asset reservation overlaps the slice.
    pub reserved: bool,
}

/// The answer of [`crate::Tx::load_gate`], one standing per leaf in query
/// order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GateContext {
    pub streams: Vec<StreamStanding>,
    pub assets: Vec<AssetStanding>,
}

/// What guard 9 reads for one claim ([`crate::ClaimContext::gate`]): the
/// answer of [`crate::Tx::load_gate`] for the gate's stream and asset
/// leaves, and, per accepted commit of a task subject, the
/// materializations and check results that acceptance recorded
/// ([`crate::Tx::load_asset_records`]). Every row read is immutable once
/// visible except the standings, which `load_gate` reads in one statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GateEvidence {
    pub context: GateContext,
    pub records: std::collections::BTreeMap<String, (Vec<MaterializationRow>, Vec<CheckResultRow>)>,
    /// The source poll each predecessor commit's acceptance wrote
    /// ([`crate::Tx::load_source_poll`]): its `covered` and `changed`.
    pub polls: std::collections::BTreeMap<String, crate::sources::SourcePollRow>,
}

/// The writes of ordering, one variant of
/// [`crate::Mutation`]. Lock 9 (`order_unit` rows ascending by
/// `(stream, position)`, then `order_stream`) covers the unit and stream
/// writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderMutation {
    /// `expect_revision` `None`: insert the stream if absent (no change
    /// when present). Else replace `start`, `revision` and
    /// `changed_at_ms` expecting the stored revision.
    PutOrderStream {
        expect_revision: Option<i64>,
        row: OrderStreamRow,
    },
    /// `expect_revision` `None`: insert the unit if absent (no change when
    /// present); the row must carry no facts and no evidence. Else replace
    /// every mutable column expecting the stored revision.
    PutOrderUnit {
        expect_revision: Option<i64>,
        row: OrderUnitRow,
    },
    InsertOrderMember(OrderMemberRow),
    InsertOrderDecision(OrderDecisionRow),
    InsertOrderMark(OrderMarkRow),
    /// Blind, like `SetReservations`: set `not_before_ms = now_ms` on at
    /// most `limit` `ready` invocations occupying positions of `stream`
    /// after `after` whose `not_before_ms` is later, in position order,
    /// skipping invocation rows another transaction holds.
    WakeGated {
        stream: String,
        after: String,
        limit: u32,
        now_ms: i64,
    },
}
