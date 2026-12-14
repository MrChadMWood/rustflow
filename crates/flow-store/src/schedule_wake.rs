//! Trusted, explicitly invoked daily wake. No clock, loop, or worker grant.

#[cfg(target_os = "linux")]
mod caller_files;
#[cfg(all(target_os = "linux", feature = "operator-scheduled-batch"))]
pub use caller_files::scheduled_batch::RetainedBatchOccurrence;
#[cfg(target_os = "linux")]
pub use caller_files::{
    BatchOperands, CallerCommandFiles, RetainedWakeAdmission, RetainedWakeEvaluation,
};

use flow_core::schedule::{
    CivilCadence, DailyCivilSchedule, MAX_SCHEDULE_DISCOVERY_EVALUATIONS,
    PendingScheduleOccurrence, PendingSchedulePage, ScheduleAdmission, ScheduleWake,
};
use flow_model::{
    Error,
    native_task::{Deployment, InvocationId},
    native_trigger::{TriggerCursor, TriggerEvaluation},
};

/// A SQLite monthly profile can span 64 inclusive civil days. Its full
/// discovery scan must cover that many revisions when wakes settle one day each.
pub fn sqlite_schedule_discovery_limit(cadence: CivilCadence) -> u32 {
    match cadence {
        CivilCadence::Monthly { .. } => 64,
        _ => MAX_SCHEDULE_DISCOVERY_EVALUATIONS,
    }
}

/// Native store adapter; callers must use trusted schedule and wake inputs.
pub trait DailyWakeStore {
    type Error;
    fn wake_deployment(&self) -> &Deployment;
    fn max_discovery_evaluations(&self, _schedule: &DailyCivilSchedule<'_>) -> u32 {
        MAX_SCHEDULE_DISCOVERY_EVALUATIONS
    }
    fn accept_daily_wake(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        wake: &PreparedWake,
    ) -> Result<bool, Self::Error>;
    fn lookup_daily_evaluation(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        id: &str,
    ) -> Result<Option<TriggerEvaluation>, Self::Error>;
    fn discover_daily(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        after: i64,
        limit: u32,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PendingSchedulePage, Self::Error>;
    fn admit_daily(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleAdmission, Self::Error>;
    fn lookup_daily_admission(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
    ) -> Result<Option<InvocationId>, Self::Error>;
}

/// The original trusted notion of this wake, not the cursor or time at retry.
pub struct WakeInput<'a> {
    pub original_cursor: &'a TriggerCursor,
    pub observed_utc: i64,
    pub page_days: usize,
    /// The canonical evaluation ID for a prepared page; `None` for no page.
    pub evaluation_id: Option<&'a str>,
}

#[derive(Debug, Clone)]
pub struct PreparedWake {
    binding: WakeBinding,
    original_cursor: TriggerCursor,
    #[cfg(target_os = "linux")]
    observed_utc: i64,
    #[cfg(target_os = "linux")]
    page_days: usize,
    wake: ScheduleWake,
}

#[derive(Debug, Clone)]
struct WakeBinding {
    deployment: Deployment,
    pin: [u8; 32],
}

impl WakeBinding {
    fn check<E>(
        &self,
        store: &impl DailyWakeStore<Error = E>,
        schedule: &DailyCivilSchedule<'_>,
    ) -> Result<(), WakeError<E>> {
        if &self.deployment != store.wake_deployment() || &self.pin != schedule.pin() {
            return Err(WakeError::Input(Error("DAILY_WAKE_BINDING_MISMATCH")));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum WakeError<E> {
    Input(Error),
    /// The caller-file boundary failed; this call issued no native write.
    Retention(Error),
    /// May be ambiguous. Stop; resolve only the retained command by lookup.
    Acceptance(E),
    Discovery(E),
    /// May be ambiguous. Stop; resolve only the retained command by lookup.
    Admission(E),
    Lookup(E),
}

#[derive(Debug)]
pub enum WakeProgress {
    /// An exact duplicate is acknowledged without selecting new work.
    EvaluationReplay,
    Discovery {
        next: Option<i64>,
        selected: Option<OccurrenceCommand>,
    },
}

#[derive(Debug, Clone)]
pub struct OccurrenceCommand {
    binding: WakeBinding,
    occurrence: PendingScheduleOccurrence,
}

/// Pure preparation. Retain the original inputs (including deployment and
/// evaluation ID) or the exact command before invoking `wake`. A restart
/// reconstitutes this from those inputs, never from the new live cursor.
pub fn prepare_wake(
    deployment: &Deployment,
    schedule: &DailyCivilSchedule<'_>,
    input: WakeInput<'_>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<PreparedWake, Error> {
    let wake = schedule.prepare(
        input.original_cursor,
        input.observed_utc,
        input.page_days,
        charge,
    )?;
    let prepared = PreparedWake {
        original_cursor: input.original_cursor.clone(),
        #[cfg(target_os = "linux")]
        observed_utc: input.observed_utc,
        #[cfg(target_os = "linux")]
        page_days: input.page_days,
        binding: WakeBinding {
            deployment: deployment.clone(),
            pin: *schedule.pin(),
        },
        wake,
    };
    if prepared.evaluation().map(|e| e.id.as_str()) != input.evaluation_id {
        return Err(Error("DAILY_WAKE_ID_MISMATCH"));
    }
    Ok(prepared)
}

impl PreparedWake {
    pub fn original_cursor(&self) -> &TriggerCursor {
        &self.original_cursor
    }
    pub fn evaluation(&self) -> Option<&TriggerEvaluation> {
        match &self.wake {
            ScheduleWake::Prepared(page) => Some(&page.evaluation),
            _ => None,
        }
    }

    pub fn evaluation_for(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
    ) -> Option<&TriggerEvaluation> {
        if &self.binding.deployment != deployment || &self.binding.pin != schedule.pin() {
            return None;
        }
        self.evaluation()
    }

    /// At most one evaluation write and one bounded discovery page. The
    /// caller retains the selected command before explicitly admitting it.
    pub fn wake<S: DailyWakeStore>(
        &self,
        store: &mut S,
        schedule: &DailyCivilSchedule<'_>,
        after: i64,
        limit: u32,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<WakeProgress, WakeError<S::Error>> {
        self.check_discovery(store, schedule, after, limit)?;
        if self.evaluation().is_some() {
            let fresh = store
                .accept_daily_wake(schedule, self)
                .map_err(WakeError::Acceptance)?;
            if !fresh {
                return Ok(WakeProgress::EvaluationReplay);
            }
        }
        let page = store
            .discover_daily(schedule, after, limit, charge)
            .map_err(WakeError::Discovery)?;
        Ok(WakeProgress::Discovery {
            next: page.next,
            selected: page
                .occurrences
                .into_iter()
                .next()
                .map(|occurrence| OccurrenceCommand {
                    binding: self.binding.clone(),
                    occurrence,
                }),
        })
    }

    fn check_discovery<S: DailyWakeStore>(
        &self,
        store: &S,
        schedule: &DailyCivilSchedule<'_>,
        after: i64,
        limit: u32,
    ) -> Result<(), WakeError<S::Error>> {
        self.binding.check(store, schedule)?;
        if after < 0 || !(1..=store.max_discovery_evaluations(schedule)).contains(&limit) {
            return Err(WakeError::Input(Error("INVALID_DAILY_WAKE_DISCOVERY")));
        }
        Ok(())
    }

    /// Positive exact evidence only. A miss is inconclusive and does not
    /// prepare, accept, select or admit anything.
    pub fn resolve_acceptance<S: DailyWakeStore>(
        &self,
        store: &S,
        schedule: &DailyCivilSchedule<'_>,
    ) -> Result<bool, WakeError<S::Error>> {
        self.binding.check(store, schedule)?;
        let Some(expected) = self.evaluation() else {
            return Ok(false);
        };
        match store
            .lookup_daily_evaluation(schedule, &expected.id)
            .map_err(WakeError::Lookup)?
        {
            Some(retained) if &retained == expected => Ok(true),
            None => Ok(false),
            _ => Err(WakeError::Input(Error("DAILY_WAKE_EVALUATION_MISMATCH"))),
        }
    }
}

impl OccurrenceCommand {
    pub fn occurrence(&self) -> &PendingScheduleOccurrence {
        &self.occurrence
    }

    /// Reconstitute the retained command from trusted caller state. Native
    /// admission and resolution still verify the exact retained request.
    pub fn from_retained(
        deployment: &Deployment,
        schedule_pin: [u8; 32],
        occurrence: PendingScheduleOccurrence,
    ) -> Self {
        Self {
            binding: WakeBinding {
                deployment: deployment.clone(),
                pin: schedule_pin,
            },
            occurrence,
        }
    }

    pub fn admit<S: DailyWakeStore>(
        &self,
        store: &mut S,
        schedule: &DailyCivilSchedule<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleAdmission, WakeError<S::Error>> {
        self.binding.check(store, schedule)?;
        store
            .admit_daily(schedule, &self.occurrence, charge)
            .map_err(WakeError::Admission)
    }

    /// No resubmission on a miss or error; only exact retained admission is positive.
    pub fn resolve_admission<S: DailyWakeStore>(
        &self,
        store: &S,
        schedule: &DailyCivilSchedule<'_>,
    ) -> Result<Option<InvocationId>, WakeError<S::Error>> {
        self.binding.check(store, schedule)?;
        store
            .lookup_daily_admission(schedule, &self.occurrence)
            .map_err(WakeError::Lookup)
    }
}
