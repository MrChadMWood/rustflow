//! The operator surface of ordered streams (`rflow streams`): the reads
//! that list and show streams with their units, marks and live occupants,
//! the two marks (`start`, `pass`, decided by [`order::decide_mark`]),
//! guard 9's retained decisions of a run, and the run context of a manual
//! run at one tick of an applied schedule.
//!
//! Every read is one read transaction and locks nothing. A mark is one
//! write transaction that takes only lock 9: the unit a pass names, then
//! the stream row.

use crate::automation::schedule;
use crate::evidence::{self, GateSubjects, Subject};
use crate::order::{self, GateSpec, MarkDecision, MarkRequest};
use crate::*;
use flow_core::tick;
use flow_store_api::orders::{
    GateQuery, OrderMarkRow, OrderOccupant, OrderStreamRow, OrderUnitRow, StreamLeaf,
};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};

/// Live occupants `list` counts per stream; more is reported as more.
pub const LIST_OCCUPANTS: u32 = 256;
/// The most units or occupants one `show` page reads.
pub const MAX_STREAM_PAGE: u32 = 256;
/// The schedule a manual tick names is not the run's flow's.
pub const SCHEDULE_FLOW_MISMATCH: &str = "SCHEDULE_FLOW_MISMATCH";
/// No schedule of that name.
pub const SCHEDULE_NOT_FOUND: &str = "SCHEDULE_NOT_FOUND";

/// One stream as `streams list` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSummary {
    pub name: String,
    /// `None` for a stream that units name but no apply, run or start
    /// created: it admits nothing until `streams start`.
    pub row: Option<OrderStreamRow>,
    /// The newest unit with facts.
    pub latest: Option<OrderUnitRow>,
    /// Live (not terminal) occupants, at most [`LIST_OCCUPANTS`].
    pub live: u32,
    /// Live occupants in `ready`: those guard 9 may be holding.
    pub ready: u32,
    /// More than [`LIST_OCCUPANTS`] are live.
    pub more: bool,
}

/// A live occupant of a unit and, for one a claim would evaluate (ready,
/// deferred or retrying), its order leaf at the cut: value, reason and
/// evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Occupant {
    pub row: OrderOccupant,
    pub gate: Option<evidence::Node>,
}

/// One stream as `streams show` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamView {
    pub name: String,
    pub row: Option<OrderStreamRow>,
    /// Units in `(after, to]`, at most `limit`.
    pub units: Vec<OrderUnitRow>,
    /// Live occupants of those positions.
    pub occupants: Vec<Occupant>,
    /// Every mark, oldest first.
    pub marks: Vec<OrderMarkRow>,
    /// Continue with `after = next_after` when the page was full.
    pub next_after: Option<String>,
    pub now_ms: i64,
}

/// What a mark recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Marked {
    pub mark: OrderMarkRow,
    /// The identical mark was already in effect: nothing was written.
    pub replayed: bool,
    pub stream: Option<OrderStreamRow>,
    /// The unit a pass marked.
    pub unit: Option<OrderUnitRow>,
}

fn valid_stream(name: &str) -> bool {
    order::valid_name(name)
}

/// The order leaf of a live occupant a claim would evaluate.
fn leaf<T: Tx + ?Sized>(tx: &mut T, occupant: &OrderOccupant) -> Result<Option<evidence::Node>> {
    if !occupant.state.is_claimable() {
        return Ok(None);
    }
    let Some(order) = GateSpec::parse(&occupant.gate)?.order else {
        return Ok(None);
    };
    let query = GateQuery {
        streams: vec![StreamLeaf {
            stream: order.stream.clone(),
            unit: order.lookup(),
        }],
        assets: Vec::new(),
    };
    let read = tx.load_gate(&query)?;
    let Some(read) = read.streams.first() else {
        return Ok(None);
    };
    let mut subjects = GateSubjects::default();
    subjects.standings.insert(
        Subject::Previous(order.stream.clone()),
        order::standing(&order, read),
    );
    Ok(Some(evidence::evaluate_gate(&order.leaf(), &subjects)))
}

impl<S: Store> Engine<S> {
    /// Up to `limit` streams named after `after`, ascending: every stream
    /// with a row and every one that units or marks name. With `waiting`,
    /// only those with a live occupant.
    pub fn list_streams(
        &mut self,
        after: Option<&str>,
        limit: u32,
        waiting: bool,
    ) -> Result<Vec<StreamSummary>> {
        require(after.is_none_or(valid_stream) && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let mut out = Vec::new();
        let mut cursor = after.map(str::to_owned);
        loop {
            let rows = tx.load_order_streams(cursor.as_deref(), limit)?;
            let names = tx.load_order_stream_names(cursor.as_deref(), limit)?;
            // A name past the last of a full page may be missing from the
            // other source: such names wait for the next round.
            let full = |len: usize| len == limit as usize;
            let horizon = [
                full(rows.len()).then(|| rows.last().map(|row| row.stream.clone())),
                full(names.len()).then(|| names.last().cloned()),
            ]
            .into_iter()
            .flatten()
            .flatten()
            .min();
            let more = horizon.is_some();
            let mut page: BTreeMap<String, Option<OrderStreamRow>> =
                names.into_iter().map(|name| (name, None)).collect();
            for row in rows {
                page.insert(row.stream.clone(), Some(row));
            }
            for (name, row) in page {
                if horizon.as_ref().is_some_and(|last| name > *last) {
                    break;
                }
                cursor = Some(name.clone());
                let occupants = tx.load_order_occupants(&name, None, LIST_OCCUPANTS + 1)?;
                let crowded = occupants.len() > LIST_OCCUPANTS as usize;
                let counted = &occupants[..occupants.len().min(LIST_OCCUPANTS as usize)];
                if waiting && counted.is_empty() {
                    continue;
                }
                let latest = tx.load_order_latest(&name)?;
                out.push(StreamSummary {
                    row,
                    latest,
                    live: counted.len() as u32,
                    ready: counted
                        .iter()
                        .filter(|occupant| occupant.state == InvocationState::Ready)
                        .count() as u32,
                    more: crowded,
                    name,
                });
                if out.len() == limit as usize {
                    return Ok(out);
                }
            }
            if !more {
                return Ok(out);
            }
        }
    }

    /// Stream `name` with its units in `(after, to]` (at most `limit`), the
    /// live occupants of those positions with the order leaf of each one a
    /// claim would evaluate, and every mark. `None` when no row, unit or
    /// mark names it.
    pub fn show_stream(
        &mut self,
        name: &str,
        after: Option<&str>,
        to: Option<&str>,
        limit: u32,
    ) -> Result<Option<StreamView>> {
        require(
            valid_stream(name)
                && after.is_none_or(order::valid_position)
                && to.is_none_or(order::valid_position)
                && (1..=MAX_STREAM_PAGE).contains(&limit),
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let row = tx.load_order_stream(name)?;
        let mut units = tx.load_order_units(name, after, limit)?;
        let full = units.len() == limit as usize;
        if let Some(to) = to {
            units.retain(|unit| unit.position.as_str() <= to);
        }
        let marks = tx.load_order_marks(name)?;
        if row.is_none() && units.is_empty() && marks.is_empty() && after.is_none() {
            return Ok(None);
        }
        let next_after = (full && units.len() == limit as usize)
            .then(|| units.last().map(|unit| unit.position.clone()))
            .flatten();
        // The occupants of the page's positions: those of a position that
        // has no unit row yet cannot exist (submission writes the row).
        let positions: BTreeSet<&str> = units.iter().map(|unit| unit.position.as_str()).collect();
        let mut occupants = Vec::new();
        if let (Some(first), Some(last)) = (units.first(), units.last()) {
            let mut seen: Option<(String, String, String)> = None;
            let start = (first.position.clone(), String::new(), String::new());
            'pages: loop {
                let at = seen.as_ref().unwrap_or(&start);
                let page =
                    tx.load_order_occupants(name, Some((&at.0, &at.1, &at.2)), MAX_STREAM_PAGE)?;
                let full = page.len() == MAX_STREAM_PAGE as usize;
                for occupant in page {
                    if occupant.member.position > last.position
                        || occupants.len() == MAX_STREAM_PAGE as usize
                    {
                        break 'pages;
                    }
                    seen = Some((
                        occupant.member.position.clone(),
                        occupant.member.run.clone(),
                        occupant.member.task.clone(),
                    ));
                    if positions.contains(occupant.member.position.as_str()) {
                        let gate = leaf(&mut tx, &occupant)?;
                        occupants.push(Occupant {
                            row: occupant,
                            gate,
                        });
                    }
                }
                if !full {
                    break;
                }
            }
        }
        Ok(Some(StreamView {
            name: name.to_owned(),
            row,
            units,
            occupants,
            marks,
            next_after,
            now_ms,
        }))
    }

    /// Record one operator mark (see [`order::decide_mark`]) atomically
    /// with what it changes. The actor is a person: the recovery
    /// evaluators' `evaluator:` names are refused.
    pub fn mark_stream(&mut self, request: &MarkRequest) -> Result<Marked> {
        let position = match &request.action {
            order::MarkAction::Start { at } => at,
            order::MarkAction::Pass { position } => position,
        };
        require(
            valid_stream(&request.stream)
                && order::valid_position(position)
                && protect::valid_actor(&request.actor)
                && protect::valid_explanation(&request.explanation),
        )?;
        automation::recovery::refuse_evaluator_actor(&request.actor)?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        // Lock 9: the unit first, then the stream.
        let unit = match &request.action {
            order::MarkAction::Pass { position } => {
                tx.lock_order_unit(&request.stream, position)?
            }
            order::MarkAction::Start { .. } => None,
        };
        let stream = tx.load_order_stream(&request.stream)?;
        let marks = tx.load_order_marks(&request.stream)?;
        match order::decide_mark(
            &self.deployment.namespace,
            stream.as_ref(),
            unit.as_ref(),
            &marks,
            request,
            now_ms,
        )? {
            MarkDecision::Replay(mark) => Ok(Marked {
                mark,
                replayed: true,
                stream,
                unit,
            }),
            MarkDecision::Record(mark, mutations) => {
                let (mut stream, mut unit) = (stream, unit);
                for mutation in &mutations {
                    match mutation {
                        Mutation::Orders(
                            flow_store_api::orders::OrderMutation::PutOrderStream { row, .. },
                        ) => stream = Some(row.clone()),
                        Mutation::Orders(flow_store_api::orders::OrderMutation::PutOrderUnit {
                            row,
                            ..
                        }) => unit = Some(row.clone()),
                        _ => {}
                    }
                }
                tx.apply(mutations)?;
                committed(tx)?;
                Ok(Marked {
                    mark,
                    replayed: false,
                    stream,
                    unit,
                })
            }
        }
    }

    /// The run context of a manual run of `flow` at tick `at_s` (Unix
    /// seconds) of applied schedule `name`: the tick and its interval as
    /// the schedule's own run would carry them, `schedule` naming it, and
    /// `params` when given. It names no `automation`: no automation started
    /// the run, and the schedule's own request for the tick is unaffected.
    ///
    /// Refused: no schedule `name` ([`SCHEDULE_NOT_FOUND`]); one targeting
    /// another flow ([`SCHEDULE_FLOW_MISMATCH`]); an instant that is not
    /// one of its ticks ([`schedule::SCHEDULE_NOT_A_TICK`]).
    pub fn schedule_tick_context(
        &mut self,
        name: &str,
        flow: &str,
        at_s: i64,
        params: &BTreeMap<String, String>,
    ) -> Result<String> {
        require(valid_key(name) && valid_key(flow))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let Some(row) = tx
            .load_automation(name)?
            .filter(|row| row.kind == AutomationKind::Schedule)
        else {
            return Err(project::refusal(
                SCHEDULE_NOT_FOUND,
                format!("no schedule {name} in this deployment; see `rflow schedules list`"),
            ));
        };
        if row.flow.as_deref() != Some(flow) {
            return Err(project::refusal(
                SCHEDULE_FLOW_MISMATCH,
                format!(
                    "schedule {name} runs flow {}, not {flow}",
                    row.flow.as_deref().unwrap_or("(none)")
                ),
            ));
        }
        let at = tick::rfc3339(at_s);
        let not_a_tick = |why: String| project::refusal(schedule::SCHEDULE_NOT_A_TICK, why);
        let definition = schedule::definition(&row.document)
            .map_err(|why| not_a_tick(format!("schedule {name} cannot be evaluated: {why}")))?;
        let tick = match definition.schedule.next_after(at_s - 1) {
            Ok(Some(tick)) if tick.at_s == at_s => tick,
            Ok(next) => {
                return Err(not_a_tick(format!(
                    "{at} is not a tick of schedule {name}; the next tick after it is {}",
                    next.map_or_else(|| "none".to_owned(), |tick| tick::rfc3339(tick.at_s))
                )));
            }
            Err(error) => {
                return Err(not_a_tick(format!(
                    "{at}: {}",
                    schedule::tick_error(name, &definition.schedule, error)
                )));
            }
        };
        let previous = definition.schedule.before(at_s).ok().flatten();
        let mut document: Json =
            serde_json::from_str(&schedule::context(name, &tick, previous.as_ref()))
                .map_err(|_| StoreError::Corrupt("a tick context".to_owned()))?;
        let object = document
            .as_object_mut()
            .ok_or_else(|| StoreError::Corrupt("a tick context".to_owned()))?;
        object.remove("automation");
        object.remove("kind");
        object.insert("schedule".into(), json!(name));
        if !params.is_empty() {
            object.insert("params".into(), json!(params));
        }
        context_document(&document).map_err(|found| Error::Invalid(vec![found]))
    }
}
