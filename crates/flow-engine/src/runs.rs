//! The active-run limit of a flow: `flows.settings.FLOW.max-active-runs`
//! and `on-limit` of an applied project.
//!
//! Without a limit a flow may have any number of active runs. With one, the
//! limit is read from the applied `flow` row in the transaction that decides:
//!
//! - `on-limit: skip`: [`Engine::submit_as`] and [`Engine::submit_flow`]
//!   refuse a new run (`RUN_LIMIT_REACHED`, nothing written) while the flow
//!   has that many active runs.
//! - `on-limit: wait` (the default): the run is admitted, and guard 7 admits
//!   none of its tasks until fewer than the limit of the flow's active runs
//!   have started or were created before it (first come by creation).
//!
//! A run is active while its submission is unfinished and not cancelled, or
//! while one of its invocations is not terminal: waiting, ready, running,
//! deferred, waiting to retry or held. A run that has started (holds an
//! attempt) is never stopped by a limit lowered later. Only runs that
//! record their flow (`run.flow`) count. A retired flow keeps its limit for
//! the runs it still has and admits no new run.

use crate::project::stored_values;
use crate::*;

/// What a flow does with a new run while it has `max_active` active runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnLimit {
    Wait,
    Skip,
}

impl OnLimit {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Wait => "wait",
            Self::Skip => "skip",
        }
    }
}

/// The applied active-run limit of one flow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunLimit {
    pub max_active: i64,
    pub on_limit: OnLimit,
}

/// The limit a flow row's effective values set, if any.
pub fn run_limit(row: &FlowRow) -> Option<RunLimit> {
    let values = stored_values(&row.document)?;
    let find = |path: &str| values.iter().find(|value| value.path == path);
    let max_active = find("max-active-runs")?.value.as_i64().filter(|n| *n > 0)?;
    let on_limit = match find("on-limit").and_then(|value| value.value.as_str()) {
        Some("skip") => OnLimit::Skip,
        _ => OnLimit::Wait,
    };
    Some(RunLimit {
        max_active,
        on_limit,
    })
}

/// The refusal of a new run of a flow at its limit with `on-limit: skip`.
pub const RUN_LIMIT_REACHED: &str = "RUN_LIMIT_REACHED";

fn reached(flow: &str, active: i64, limit: &RunLimit) -> Error {
    Error::Invalid(vec![Diagnostic {
        code: RUN_LIMIT_REACHED,
        task: None,
        message: format!(
            "flow {flow} has {active} active run{} (max-active-runs {}, on-limit skip); \
             no run was started",
            if active == 1 { "" } else { "s" },
            limit.max_active
        ),
    }])
}

/// The limit of a flow, as one claim transaction reads it (each flow once).
#[derive(Default)]
pub(crate) struct ClaimLimits {
    flows: BTreeMap<String, Option<i64>>,
    runs: BTreeMap<String, Option<RunAdmission>>,
}

impl ClaimLimits {
    /// Fill `ctx.run_limit` for a run of a flow with a limit. Never waits
    /// for another transaction's admission anchor.
    pub(crate) fn fill<T: Tx>(&mut self, tx: &mut T, ctx: &mut ClaimContext) -> Result<()> {
        let Some(flow) = ctx.run.flow.clone() else {
            return Ok(());
        };
        let max_active = match self.flows.get(&flow) {
            Some(known) => *known,
            None => {
                let known = tx
                    .load_flow(&flow)?
                    .as_ref()
                    .and_then(run_limit)
                    .map(|limit| limit.max_active);
                self.flows.insert(flow.clone(), known);
                known
            }
        };
        let Some(max_active) = max_active else {
            return Ok(());
        };
        let admission = match self.runs.get(&ctx.run.run) {
            Some(known) => *known,
            None => {
                let known = tx.load_run_admission(&flow, Some(&ctx.run), false)?;
                self.runs.insert(ctx.run.run.clone(), known);
                known
            }
        };
        ctx.run_limit = Some(RunLimitContext {
            flow,
            max_active,
            admission,
        });
        Ok(())
    }
}

/// The checks of a new run of `flow`, in the transaction that admits it: a
/// retired flow is refused (`FLOW_RETIRED`), and with `on-limit: skip` a
/// flow at its limit. Takes the flow's admission anchor, so concurrent
/// submissions are counted in order.
pub(crate) fn admit_new<T: Tx>(tx: &mut T, flow: &str) -> Result<()> {
    let row = tx.load_flow(flow)?;
    if row
        .as_ref()
        .is_some_and(|row| row.state == FlowState::Retired)
    {
        return Err(crate::project::retired(flow));
    }
    let Some(limit) = row.as_ref().and_then(run_limit) else {
        return Ok(());
    };
    if limit.on_limit != OnLimit::Skip {
        return Ok(());
    }
    let admission = tx
        .load_run_admission(flow, None, true)?
        .ok_or_else(|| StoreError::Corrupt("a waiting anchor was not taken".into()))?;
    if admission.ahead >= limit.max_active {
        return Err(reached(flow, admission.ahead, &limit));
    }
    Ok(())
}

/// A run's place under its flow's limit, for reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLimitView {
    pub flow: String,
    pub limit: RunLimit,
    /// Active runs of the flow that have started or come before this run.
    pub ahead: i64,
    pub started: bool,
}

impl RunLimitView {
    /// Whether none of the run's tasks is admitted until another run of the
    /// flow finishes.
    pub fn waiting(&self) -> bool {
        !self.started && self.ahead >= self.limit.max_active
    }
}

impl<S: Store> Engine<S> {
    /// Admit a run of `plan` that records `flow` as its flow (`run.flow`),
    /// as [`Engine::submit`] does otherwise: the run counts toward the
    /// flow's applied active-run limit, and with `on-limit: skip` a new run
    /// at the limit is refused with `RUN_LIMIT_REACHED`. The flow need not
    /// be registered; a flow no project applied has no limit. Without a run
    /// key, a new key is generated.
    pub fn submit_as(
        &mut self,
        plan: &PlanSpec,
        request: &RunRequest,
        flow: &str,
    ) -> Result<Submitted> {
        require(valid_key(flow))?;
        crate::refuse_evaluator(plan)?;
        self.submit_linked(plan, request, None, Some(flow))
            .map(|(submitted, _)| submitted)
    }

    /// The applied active-run limit of `flow`, if any.
    pub fn run_limit(&mut self, flow: &str) -> Result<Option<RunLimit>> {
        require(valid_key(flow))?;
        let mut tx = self.store.begin(Intent::Read)?;
        Ok(tx.load_flow(flow)?.as_ref().and_then(run_limit))
    }

    /// Where `run` stands under its flow's active-run limit; `None` for a
    /// run of no flow, or of a flow without a limit.
    pub fn run_limit_view(&mut self, run: &str) -> Result<Option<RunLimitView>> {
        require(valid_key(run))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let Some(row) = tx.load_submit_context(run)?.run else {
            return Ok(None);
        };
        let Some(flow) = row.flow.clone() else {
            return Ok(None);
        };
        let Some(limit) = tx.load_flow(&flow)?.as_ref().and_then(run_limit) else {
            return Ok(None);
        };
        let admission = tx
            .load_run_admission(&flow, Some(&row), true)?
            .unwrap_or_default();
        Ok(Some(RunLimitView {
            flow,
            limit,
            ahead: admission.ahead,
            started: admission.started,
        }))
    }
}
