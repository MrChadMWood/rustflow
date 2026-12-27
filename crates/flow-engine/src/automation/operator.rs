//! Operator actions on an automation (AU-04): pause and resume, each one
//! short transaction under the automation's row lock, so an evaluator
//! either sees the state before or after.
//!
//! - Pause sets `paused` and `due_at_ms` to none: no evaluator takes it,
//!   and requests already pending are still dispatched.
//! - Resume sets `active` and `due_at_ms` to now: the next pass evaluates
//!   it from the cursor it kept, so the ticks it missed while paused follow
//!   its catch-up policy (`latest`: one run).
//!
//! Neither moves the cursor or its revision. Pausing a paused automation
//! or resuming an active one writes nothing and reports `changed: false`.
//! An ended (`retired`, `completed`, `cancelled`) automation is refused
//! with [`AUTOMATION_ENDED`]. When the project file sets `paused`, an
//! operator state that disagrees is shown by the next plan as `drifted`
//! and restored by its apply (PC-12); otherwise the state is the
//! operator's alone. A schedule's skip of one tick is
//! [`super::schedule`]'s ([`Engine::skip_tick`]).

use crate::project::refusal;
use crate::*;

/// An operator action on an automation that has ended.
pub const AUTOMATION_ENDED: &str = "AUTOMATION_ENDED";

/// What an operator action did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Operated {
    /// The row after the action.
    pub row: AutomationRow,
    /// `false`: it was already in that state, and nothing was written.
    pub changed: bool,
}

pub(crate) fn ended(row: &AutomationRow) -> Error {
    refusal(
        AUTOMATION_ENDED,
        format!(
            "{} {} is {}; declaring it in the project again reactivates it",
            row.kind.as_str(),
            row.name,
            row.state.as_str()
        ),
    )
}

impl<S: Store> Engine<S> {
    /// Pause automation `name` of `kind`; `None` when there is none of
    /// that name and kind.
    pub fn pause_automation(
        &mut self,
        kind: AutomationKind,
        name: &str,
    ) -> Result<Option<Operated>> {
        self.set_paused(kind, name, true)
    }

    /// Resume automation `name` of `kind`: due at once from its cursor.
    pub fn resume_automation(
        &mut self,
        kind: AutomationKind,
        name: &str,
    ) -> Result<Option<Operated>> {
        self.set_paused(kind, name, false)
    }

    fn set_paused(
        &mut self,
        kind: AutomationKind,
        name: &str,
        paused: bool,
    ) -> Result<Option<Operated>> {
        require(valid_key(name))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let Some(row) = tx.load_automation(name)?.filter(|row| row.kind == kind) else {
            return Ok(None);
        };
        if row.state.ended() {
            return Err(ended(&row));
        }
        let want = if paused {
            AutomationState::Paused
        } else {
            AutomationState::Active
        };
        if row.state == want {
            return Ok(Some(Operated {
                row,
                changed: false,
            }));
        }
        let mut next = row.clone();
        next.state = want;
        if paused {
            next.due_at_ms = None;
            next.paused_at_ms = Some(now_ms);
        } else {
            next.due_at_ms = Some(now_ms);
            next.paused_at_ms = None;
        }
        tx.apply(vec![Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next.clone(),
        }])?;
        committed(tx)?;
        Ok(Some(Operated {
            row: next,
            changed: true,
        }))
    }
}
