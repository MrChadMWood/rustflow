//! Pure, externally woken preparation for one bounded civil schedule.
//! Only native trigger acceptance can make a prepared page durable.

use flow_model::{
    Error, Limits,
    calendar::{PinnedCalendar, day_of_month},
    identity::{blob_digest, sha256_bytes},
    native_task::valid_key,
    native_trigger::{
        CatalogTaskCut, MAX_TRIGGER_REQUESTS, TriggerCursor, TriggerEvaluation, TriggerRequest,
    },
    partition::window::{LocalGrain, LocalWindow, WeekStart},
};

const DAY: i64 = 86_400;
const HOUR: i64 = 3_600;
const CURSOR: &[u8] = b"rustflow/daily-civil-cursor/v1\0";
/// Reserved delivery markers, shared with the native pending queries.
pub const SCHEDULE_REQUEST_PREFIX: &[u8] = b"rustflow/daily-civil-request/v1\0";
pub const SCHEDULE_TICK_KEY_PREFIX: &str = "schedule-tick-v1:";
pub const SCHEDULE_EVALUATION_ID_PREFIX: &str = "schedule-eval-v1:";
const HEADER: usize = 32 + 8 + 8;
const ENTRY: usize = 1 + 8;
pub const MAX_SCHEDULE_DISCOVERY_EVALUATIONS: u32 = 16;
pub const MAX_SCHEDULE_BACKFILL_MEMBERS: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingScheduleOccurrence {
    pub evaluation_id: String,
    pub request: TriggerRequest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSchedulePage {
    pub occurrences: Vec<PendingScheduleOccurrence>,
    /// Exclusive evaluation revision for the next page of this trigger.
    /// This is not a delivery or progress watermark.
    pub next: Option<i64>,
}

/// Neither a schedule key nor a schedule payload may use generic trigger delivery.
pub fn reserves_schedule_delivery(request: &TriggerRequest) -> bool {
    request.key.starts_with(SCHEDULE_TICK_KEY_PREFIX)
        || request.payload.starts_with(SCHEDULE_REQUEST_PREFIX)
}

/// Inclusive local dates, expressed as days from 1970-01-01 on the civil axis.
/// Every real tick is eligible until it is more than `max_lateness_seconds` old.
#[derive(Debug, Clone, Copy)]
pub struct DailyCivilSpec {
    pub first_day: i64,
    pub last_day: i64,
    pub second_of_day: u32,
    pub max_lateness_seconds: u32,
}

/// Inclusive epoch hours on the schedule's clock axis, at the pinned second.
#[derive(Debug, Clone, Copy)]
pub struct HourlySpec {
    pub first_hour: i64,
    pub last_hour: i64,
    pub second_of_hour: u32,
    pub max_lateness_seconds: u32,
}

pub type HourlyUtcSpec = HourlySpec;

struct CivilRange {
    first: i64,
    last: i64,
    second: u32,
    max_lateness_seconds: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum CivilCadence {
    #[default]
    Daily,
    Weekly {
        weekday: WeekStart,
    },
    Monthly {
        day: u8,
    },
    Hourly,
    #[serde(rename = "hourly_civil")]
    HourlyCivil {
        fold: HourlyFold,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HourlyFold {
    First,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissedTickPolicy {
    #[default]
    CatchUp,
    Skip,
    Coalesce,
}

impl CivilCadence {
    fn schedules(self, period: i64) -> bool {
        match self {
            Self::Daily | Self::Hourly | Self::HourlyCivil { .. } => true,
            Self::Weekly { weekday } => period.rem_euclid(7) == weekday.epoch_day_offset(),
            Self::Monthly { day } => day_of_month(period) == day,
        }
    }

    pub fn is_hourly(self) -> bool {
        matches!(self, Self::Hourly | Self::HourlyCivil { .. })
    }

    fn period_width(self) -> i64 {
        if self.is_hourly() { HOUR } else { DAY }
    }
}

/// Immutable binding built from trusted schedule registration inputs, never
/// from an occurrence payload. This is not a deployment authorization record.
pub struct DailyCivilSchedule<'a> {
    trigger: &'a str,
    range: CivilRange,
    cadence: CivilCadence,
    calendar: &'a PinnedCalendar,
    min_offset: i64,
    max_offset: i64,
    missed_tick_policy: MissedTickPolicy,
    catch_up_pin: [u8; 32],
    pin: [u8; 32],
    target: CatalogTaskCut,
    target_digest: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickDecision {
    Request { due_utc: i64 },
    MissedDeadline { due_utc: i64 },
    CivilGap { settled_utc: i64 },
    NotScheduled { settled_utc: i64 },
    SkippedLate { due_utc: i64 },
    Coalesced { due_utc: i64 },
}

impl TickDecision {
    fn entry(self) -> (u8, i64) {
        match self {
            Self::CivilGap { settled_utc } => (0, settled_utc),
            Self::MissedDeadline { due_utc } => (1, due_utc),
            Self::Request { due_utc } => (2, due_utc),
            Self::NotScheduled { settled_utc } => (3, settled_utc),
            Self::SkippedLate { due_utc } => (4, due_utc),
            Self::Coalesced { due_utc } => (5, due_utc),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedSchedulePage {
    /// Epoch hour on the schedule's clock axis, otherwise civil epoch day.
    pub first_period: i64,
    pub decisions: Vec<TickDecision>,
    pub evaluation: TriggerEvaluation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleWake {
    Prepared(PreparedSchedulePage),
    NotDue { eligible_at_utc: i64 },
    Exhausted,
}

/// The original root identity on replay; no outcome is a worker grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScheduleAdmission {
    Admitted(flow_model::native_task::InvocationId),
    Waiting,
    /// The owner settled this intent without admitting a root.
    Skipped,
}

/// Identity of the exact evaluation bytes bound by a native admission record.
/// Only persist this after verifying the occurrence against trusted config.
/// During restore this compares that already-verified cut; it does not recreate
/// the calendar or authorize a new occurrence.
pub fn admission_evidence(
    namespace: &str,
    pin: &[u8],
    target: &str,
    ordinal: i64,
    evaluation: &TriggerEvaluation,
    key: &str,
) -> Option<[u8; 32]> {
    evaluation.validated_next_revision()?;
    let cursor = evaluation.next_cursor.strip_prefix(CURSOR)?;
    let request = evaluation.requests.iter().find(|r| r.key == key)?;
    let body = request.payload.strip_prefix(SCHEDULE_REQUEST_PREFIX)?;
    let local = read_i64(body.get(32..40)?);
    if ordinal <= 0
        || pin.len() != 32
        || cursor.get(..32)? != pin
        || body.get(..32)? != pin
        || body.get(48..)? != target.as_bytes()
        || key != format!("{SCHEDULE_TICK_KEY_PREFIX}{local}")
    {
        return None;
    }
    let mut bytes = b"rustflow/daily-schedule-admission/v1\0".to_vec();
    bytes.extend_from_slice(&ordinal.to_be_bytes());
    bytes.extend_from_slice(&evaluation.expected_revision.to_be_bytes());
    let mut field = |value: &[u8]| {
        bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
        bytes.extend_from_slice(value);
    };
    for value in [
        namespace.as_bytes(),
        evaluation.trigger.as_bytes(),
        pin,
        target.as_bytes(),
        evaluation.id.as_bytes(),
        key.as_bytes(),
        &evaluation.next_cursor,
    ] {
        field(value);
    }
    for r in &evaluation.requests {
        field(r.key.as_bytes());
        field(&r.payload);
    }
    Some(sha256_bytes(&bytes))
}

/// Validate the retained framing of a stock one-day evaluation that linked
/// exactly one request. The writer separately verifies the pinned calendar
/// and typed declaration before recording a terminal disposition.
pub fn verify_single_day_request(
    pin: &[u8],
    target: &str,
    evaluation: &TriggerEvaluation,
    key: &str,
) -> Option<()> {
    single_day_request_times(pin, target, evaluation, key).map(|_| ())
}

/// Read the original due time and observed cut from verified one-day framing.
pub fn single_day_request_times(
    pin: &[u8],
    target: &str,
    evaluation: &TriggerEvaluation,
    key: &str,
) -> Option<(i64, i64)> {
    let [request] = evaluation.requests.as_slice() else {
        return None;
    };
    let cursor = evaluation.next_cursor.strip_prefix(CURSOR)?;
    let (header, [tag, due @ ..]) = cursor.split_at_checked(HEADER)? else {
        return None;
    };
    if due.len() != ENTRY - 1 {
        return None;
    }
    let payload = request.payload.strip_prefix(SCHEDULE_REQUEST_PREFIX)?;
    let local = read_i64(payload.get(32..40)?);
    let cut = read_i64(&header[32..40]);
    let day = read_i64(&header[40..48]);
    let due_utc = read_i64(due);
    (evaluation.validated_next_revision() == Some(1)
        && evaluation.id == evaluation_id(0, &evaluation.next_cursor)
        && &header[..32] == pin
        && payload.get(..32)? == pin
        && payload.get(40..48)? == due
        && payload.get(48..)? == target.as_bytes()
        && request.key == key
        && key == format!("{SCHEDULE_TICK_KEY_PREFIX}{local}")
        && local.div_euclid(DAY) == day
        && *tag == 2
        && due_utc <= cut)
        .then_some((due_utc, cut))
}

fn evaluation_id(revision: i64, cursor: &[u8]) -> String {
    let mut material = revision.to_be_bytes().to_vec();
    material.extend_from_slice(cursor);
    format!("{SCHEDULE_EVALUATION_ID_PREFIX}{}", blob_digest(&material))
}

fn local_seconds(period: i64, width: i64, second: u32) -> Result<i64, Error> {
    (i128::from(period) * i128::from(width) + i128::from(second))
        .try_into()
        .map_err(|_| Error("INVALID_SCHEDULE_RANGE"))
}

impl<'a> DailyCivilSchedule<'a> {
    /// The authenticated caller supplies the immutable target and pinned
    /// calendar. This does not resolve a latest target or activate a trigger.
    pub fn new(
        trigger: &'a str,
        spec: DailyCivilSpec,
        calendar: &'a PinnedCalendar,
        target: &CatalogTaskCut,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::with_cadence(
            trigger,
            spec,
            CivilCadence::Daily,
            calendar,
            target,
            limits,
            charge,
        )
    }

    pub fn with_cadence(
        trigger: &'a str,
        spec: DailyCivilSpec,
        cadence: CivilCadence,
        calendar: &'a PinnedCalendar,
        target: &CatalogTaskCut,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        if cadence.is_hourly() {
            return Err(Error("INVALID_DAILY_SCHEDULE"));
        }
        Self::with_range(
            trigger,
            CivilRange {
                first: spec.first_day,
                last: spec.last_day,
                second: spec.second_of_day,
                max_lateness_seconds: spec.max_lateness_seconds,
            },
            cadence,
            calendar,
            target,
            limits,
            charge,
        )
    }

    pub fn hourly_utc(
        trigger: &'a str,
        spec: HourlyUtcSpec,
        calendar: &'a PinnedCalendar,
        target: &CatalogTaskCut,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        Self::with_hourly_cadence(
            trigger,
            spec,
            CivilCadence::Hourly,
            calendar,
            target,
            limits,
            charge,
        )
    }

    pub fn with_hourly_cadence(
        trigger: &'a str,
        spec: HourlySpec,
        cadence: CivilCadence,
        calendar: &'a PinnedCalendar,
        target: &CatalogTaskCut,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        if !cadence.is_hourly() {
            return Err(Error("INVALID_HOURLY_SCHEDULE"));
        }
        Self::with_range(
            trigger,
            CivilRange {
                first: spec.first_hour,
                last: spec.last_hour,
                second: spec.second_of_hour,
                max_lateness_seconds: spec.max_lateness_seconds,
            },
            cadence,
            calendar,
            target,
            limits,
            charge,
        )
    }

    fn with_range(
        trigger: &'a str,
        range: CivilRange,
        cadence: CivilCadence,
        calendar: &'a PinnedCalendar,
        target: &CatalogTaskCut,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let hourly = cadence.is_hourly();
        let width = cadence.period_width();
        if !valid_key(trigger) || i64::from(range.second) >= width {
            if hourly {
                return Err(Error("INVALID_HOURLY_SCHEDULE"));
            }
            return Err(Error("INVALID_DAILY_SCHEDULE"));
        }
        if matches!(cadence, CivilCadence::Monthly { day } if !(1..=31).contains(&day)) {
            return Err(Error("INVALID_MONTHLY_SCHEDULE_DAY"));
        }
        // A zero-offset season does not qualify as UTC.
        if cadence == CivilCadence::Hourly && !calendar.is_fixed_utc() {
            return Err(Error("HOURLY_SCHEDULE_REQUIRES_UTC"));
        }
        let preceding = range
            .last
            .checked_sub(range.first)
            .filter(|n| *n >= 0)
            .ok_or(Error("INVALID_SCHEDULE_RANGE"))?;
        let window = LocalWindow::containing(
            if hourly {
                LocalGrain::Hour
            } else {
                LocalGrain::Day
            },
            local_seconds(range.last, width, range.second)?,
            preceding,
        )?;
        calendar.validate_local_window(window, limits, charge)?;
        charge(calendar.intervals().len())?;
        let mut min_offset = i32::MAX;
        let mut max_offset = i32::MIN;
        for interval in calendar.intervals() {
            min_offset = min_offset.min(interval.offset_seconds);
            max_offset = max_offset.max(interval.offset_seconds);
        }
        // One slot's latest possible instant must be no later than the next
        // slot's earliest. Only hourly civil admits equality: two real labels
        // cannot resolve to one UTC instant, and a later gap uses the latest
        // bound of its own slot. So only a gap followed by a real tick can tie.
        let civil_hourly = matches!(cadence, CivilCadence::HourlyCivil { .. });
        let span = i64::from(max_offset) - i64::from(min_offset);
        if calendar.intervals().is_empty() || span > width || (span == width && !civil_hourly) {
            return Err(Error("UNSUPPORTED_SCHEDULE_OFFSET_SPAN"));
        }

        // The IDs/keys have bounded ASCII grammars without NULs.
        charge(1024)?;
        let target_digest = target.digest().ok_or(Error("INVALID_SCHEDULE_TARGET"))?;
        // Preserve the exact daily, weekly and monthly descriptors. Each non-daily
        // cadence pins its domain and selector even for a one-date range.
        let domain = match cadence {
            CivilCadence::Daily => "rustflow/daily-civil-schedule/v1".into(),
            CivilCadence::Weekly { weekday } => format!(
                "rustflow/weekly-civil-schedule/v1\0{}",
                weekday.epoch_day_offset()
            ),
            CivilCadence::Monthly { day } => format!("rustflow/monthly-civil-schedule/v1\0{day}"),
            CivilCadence::Hourly => "rustflow/hourly-utc-schedule/v1".into(),
            CivilCadence::HourlyCivil {
                fold: HourlyFold::First,
            } => "rustflow/hourly-civil-schedule/v1\0first".into(),
        };
        let descriptor = format!(
            "{domain}\0{trigger}\0{}\0{target_digest}\0{}\0{}\0{}\0{}",
            calendar.contract_id(),
            range.first,
            range.last,
            range.second,
            range.max_lateness_seconds,
        );
        let catch_up_pin = sha256_bytes(descriptor.as_bytes());
        Ok(Self {
            trigger,
            range,
            cadence,
            calendar,
            min_offset: i64::from(min_offset),
            max_offset: i64::from(max_offset),
            missed_tick_policy: MissedTickPolicy::CatchUp,
            catch_up_pin,
            pin: catch_up_pin,
            target: target.clone(),
            target_digest,
        })
    }

    pub fn trigger(&self) -> &str {
        self.trigger
    }

    /// Bind policy while constructing a new trusted registration, before
    /// preparing any pages or accepting any occurrences.
    pub fn with_missed_tick_policy(mut self, policy: MissedTickPolicy) -> Self {
        self.missed_tick_policy = policy;
        self.pin = if policy == MissedTickPolicy::CatchUp {
            self.catch_up_pin
        } else {
            let mut descriptor = b"rustflow/schedule-missed-tick-policy/v1\0".to_vec();
            descriptor.extend_from_slice(&self.catch_up_pin);
            descriptor.extend_from_slice(if policy == MissedTickPolicy::Skip {
                b"skip"
            } else {
                b"coalesce"
            });
            sha256_bytes(&descriptor)
        };
        self
    }

    pub fn cadence(&self) -> CivilCadence {
        self.cadence
    }

    pub fn is_single_day(&self) -> bool {
        self.cadence == CivilCadence::Daily && self.range.first == self.range.last
    }

    pub fn target(&self) -> &CatalogTaskCut {
        &self.target
    }

    pub fn target_digest(&self) -> &str {
        &self.target_digest
    }

    pub fn pin(&self) -> &[u8; 32] {
        &self.pin
    }

    /// Reconstruct one civil request from the exact tick key. This proves
    /// content only, not a wake cut, accepted evaluation or pending status.
    pub fn occurrence_request(
        &self,
        key: &str,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<TriggerRequest, Error> {
        let invalid = Error("INVALID_SCHEDULE_OCCURRENCE");
        let local = self.local_seconds(self.occurrence_period(key)?)?;
        charge(512)?;
        let candidates = self.calendar.resolve_local(local, charge)?;
        Ok(self.request(local, *candidates.first().ok_or(invalid)?))
    }

    /// Read the epoch day or hour on the schedule's clock from a canonical key.
    /// A key alone proves neither eligibility nor acceptance.
    pub fn occurrence_period(&self, key: &str) -> Result<i64, Error> {
        let invalid = Error("INVALID_SCHEDULE_OCCURRENCE");
        if !valid_key(key) {
            return Err(invalid);
        }
        let local: i64 = key
            .strip_prefix(SCHEDULE_TICK_KEY_PREFIX)
            .and_then(|value| value.parse().ok())
            .ok_or(invalid)?;
        let period = local.div_euclid(self.cadence.period_width());
        if !(self.range.first..=self.range.last).contains(&period)
            || self.period_request_key(period)? != key
        {
            return Err(invalid);
        }
        Ok(period)
    }

    pub fn occurrence_day(&self, key: &str) -> Result<i64, Error> {
        self.require_day_period()?;
        self.occurrence_period(key)
    }

    /// `observed_utc` is an explicit, inclusive wake cut in UTC epoch seconds.
    /// Repeat with the same inputs, or retain the exact evaluation for replay
    /// after an unknown acceptance outcome. Neither preparation nor `NotDue`
    /// mutates the supplied cursor.
    pub fn prepare(
        &self,
        cursor: &TriggerCursor,
        observed_utc: i64,
        page_periods: usize,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleWake, Error> {
        if !(1..=MAX_TRIGGER_REQUESTS).contains(&page_periods) {
            return Err(Error("INVALID_SCHEDULE_PAGE_SIZE"));
        }
        charge(1)?;
        let first_period = self.resume_period(cursor, observed_utc, charge)?;
        if first_period > self.range.last {
            return Ok(ScheduleWake::Exhausted);
        }
        self.prepare_page(
            cursor.revision,
            first_period,
            observed_utc,
            page_periods,
            charge,
        )
    }

    /// Check content only. An equal envelope is not evidence of acceptance:
    /// the caller must obtain it from a retained evaluation lookup for this
    /// trigger. Rebuild the bounded page (including its ordered request list)
    /// with the same rules as preparation, then require the exact tick key.
    pub fn verify_occurrence_content(
        &self,
        evaluation: &TriggerEvaluation,
        request_key: &str,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.verify_occurrence_observed_utc(evaluation, request_key, charge)
            .map(|_| ())
    }

    /// Verify the retained page's content and return its observation cut in
    /// epoch seconds. The caller must establish acceptance independently.
    pub fn verify_occurrence_observed_utc(
        &self,
        evaluation: &TriggerEvaluation,
        request_key: &str,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<i64, Error> {
        let mismatch = Error("SCHEDULE_OCCURRENCE_MISMATCH");
        if evaluation.trigger != self.trigger || !valid_key(request_key) {
            return Err(mismatch);
        }
        let (cut, first, entries) = self.page_fields(&evaluation.next_cursor)?;
        if !self.matches_page(evaluation, cut, first, entries, charge)?
            || !evaluation.requests.iter().any(|r| r.key == request_key)
        {
            return Err(mismatch);
        }
        Ok(cut)
    }

    /// Inspect the retained day decision for a day-based cadence.
    pub fn verify_day(
        &self,
        evaluation: &TriggerEvaluation,
        day: i64,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<TickDecision, Error> {
        self.require_day_period()?;
        self.verify_period(evaluation, day, charge)
    }

    /// Verify the exact retained page and read one period's decision.
    pub fn verify_period(
        &self,
        evaluation: &TriggerEvaluation,
        period: i64,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<TickDecision, Error> {
        let mismatch = Error("SCHEDULE_OCCURRENCE_MISMATCH");
        let (cut, first, entries) = self.page_fields(&evaluation.next_cursor)?;
        let index =
            usize::try_from(period.checked_sub(first).ok_or(mismatch)?).map_err(|_| mismatch)?;
        let entry = entries.get(index).ok_or(mismatch)?;
        if !self.matches_page(evaluation, cut, first, entries, charge)? {
            return Err(mismatch);
        }
        let time = read_i64(&entry[1..]);
        match entry[0] {
            0 => Ok(TickDecision::CivilGap { settled_utc: time }),
            1 => Ok(TickDecision::MissedDeadline { due_utc: time }),
            2 => Ok(TickDecision::Request { due_utc: time }),
            3 => Ok(TickDecision::NotScheduled { settled_utc: time }),
            4 => Ok(TickDecision::SkippedLate { due_utc: time }),
            5 => Ok(TickDecision::Coalesced { due_utc: time }),
            _ => Err(mismatch),
        }
    }

    pub fn day_request_key(&self, day: i64) -> Result<String, Error> {
        self.require_day_period()?;
        self.period_request_key(day)
    }

    pub fn period_request_key(&self, period: i64) -> Result<String, Error> {
        if !self.cadence.schedules(period) {
            return Err(Error("INVALID_SCHEDULE_OCCURRENCE"));
        }
        let local = self.local_seconds(period)?;
        Ok(format!("{SCHEDULE_TICK_KEY_PREFIX}{local}"))
    }

    fn local_seconds(&self, period: i64) -> Result<i64, Error> {
        local_seconds(period, self.cadence.period_width(), self.range.second)
    }

    fn require_day_period(&self) -> Result<(), Error> {
        if self.cadence.is_hourly() {
            return Err(Error("INVALID_SCHEDULE_OCCURRENCE"));
        }
        Ok(())
    }

    /// Append candidates from one retained evaluation. Non-schedule or changed
    /// pages are not eligible; work-meter and reconstruction errors propagate.
    /// Only a store snapshot may supply the acceptance and pending facts.
    pub fn collect_pending_occurrences(
        &self,
        evaluation: TriggerEvaluation,
        pending: impl Fn(&TriggerRequest) -> bool,
        occurrences: &mut Vec<PendingScheduleOccurrence>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        let Ok((cut, first, entries)) = self.page_fields(&evaluation.next_cursor) else {
            return Ok(());
        };
        if self.matches_page(&evaluation, cut, first, entries, charge)? {
            for request in evaluation.requests.into_iter().filter(pending) {
                occurrences.push(PendingScheduleOccurrence {
                    evaluation_id: evaluation.id.clone(),
                    request,
                });
            }
        }
        Ok(())
    }

    fn matches_page(
        &self,
        evaluation: &TriggerEvaluation,
        cut: i64,
        first: i64,
        entries: &[[u8; ENTRY]],
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<bool, Error> {
        let revision = evaluation.expected_revision;
        if evaluation.trigger != self.trigger
            || revision < 0
            || (revision == 0) != (first == self.range.first)
            || evaluation.requests.len() > entries.len()
        {
            return Ok(false);
        }
        charge(evaluation.next_cursor.len() - CURSOR.len())?;
        let ScheduleWake::Prepared(page) =
            self.prepare_page(revision, first, cut, entries.len(), charge)?
        else {
            return Ok(false);
        };
        Ok(page.evaluation == *evaluation)
    }

    /// Derive the entry from the pinned clock label and a wake cut. Both page
    /// creation and civil-hour resume use this exact decision.
    fn period_decision(
        &self,
        period: i64,
        observed_utc: i64,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(i64, TickDecision), Error> {
        let local = self.local_seconds(period)?;
        let scheduled = self.cadence.schedules(period);
        let decision = if scheduled
            // UTC candidates are ascending: retain exactly the earliest fold.
            && let Some(due_utc) = self.calendar.resolve_local(local, charge)?.first().copied()
        {
            if i128::from(observed_utc) - i128::from(due_utc)
                > i128::from(self.range.max_lateness_seconds)
            {
                TickDecision::MissedDeadline { due_utc }
            } else {
                TickDecision::Request { due_utc }
            }
        } else {
            // Settle a missing label when every offset would put it at/before
            // the cut. An off-cadence day uses the same bound.
            let settled_utc = local
                .checked_sub(self.min_offset)
                .ok_or(Error("INVALID_SCHEDULE_RANGE"))?;
            if scheduled {
                TickDecision::CivilGap { settled_utc }
            } else {
                TickDecision::NotScheduled { settled_utc }
            }
        };
        Ok((local, decision))
    }

    fn latest_coalesced_period(
        &self,
        first_period: i64,
        observed_utc: i64,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Option<i64>, Error> {
        if self.missed_tick_policy != MissedTickPolicy::Coalesce {
            return Ok(None);
        }
        let latest_local = i128::from(observed_utc) + i128::from(self.max_offset);
        let upper = (latest_local - i128::from(self.range.second))
            .div_euclid(i128::from(self.cadence.period_width()))
            .min(i128::from(self.range.last));
        if upper < i128::from(first_period) {
            return Ok(None);
        }
        let earliest_due = i128::from(observed_utc) - i128::from(self.range.max_lateness_seconds);
        for period in (first_period..=upper as i64).rev() {
            charge(1)?;
            let (_, decision) = self.period_decision(period, observed_utc, charge)?;
            let (_, instant) = decision.entry();
            if i128::from(instant) < earliest_due {
                break;
            }
            if matches!(decision, TickDecision::Request { due_utc } if due_utc <= observed_utc) {
                return Ok(Some(period));
            }
        }
        Ok(None)
    }

    fn apply_missed_tick_policy(
        &self,
        period: i64,
        decision: TickDecision,
        observed_utc: i64,
        latest: Option<i64>,
    ) -> TickDecision {
        let TickDecision::Request { due_utc } = decision else {
            return decision;
        };
        match self.missed_tick_policy {
            MissedTickPolicy::Skip if due_utc < observed_utc => {
                TickDecision::SkippedLate { due_utc }
            }
            MissedTickPolicy::Coalesce if latest.is_some_and(|latest| period < latest) => {
                TickDecision::Coalesced { due_utc }
            }
            _ => decision,
        }
    }

    fn prepare_page(
        &self,
        revision: i64,
        first_period: i64,
        observed_utc: i64,
        page_periods: usize,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleWake, Error> {
        // At most one request/record per examined period, including gaps
        // and expired periods. A long downtime cannot grow a page.
        charge(CURSOR.len() + HEADER + page_periods * (ENTRY + 512))?;
        let mut decisions = Vec::with_capacity(page_periods);
        let mut requests = Vec::with_capacity(page_periods);
        let mut next_cursor = Vec::with_capacity(CURSOR.len() + HEADER + page_periods * ENTRY);
        next_cursor.extend_from_slice(CURSOR);
        next_cursor.extend_from_slice(&self.pin);
        next_cursor.extend_from_slice(&observed_utc.to_be_bytes());
        next_cursor.extend_from_slice(&first_period.to_be_bytes());
        // Choose across the retained range at this cut, independent of page size.
        let latest = self.latest_coalesced_period(first_period, observed_utc, charge)?;
        for period in (first_period..=self.range.last).take(page_periods) {
            let (local, decision) = self.period_decision(period, observed_utc, charge)?;
            let decision = self.apply_missed_tick_policy(period, decision, observed_utc, latest);
            let (tag, eligible_at_utc) = decision.entry();
            if eligible_at_utc > observed_utc {
                if decisions.is_empty() {
                    return Ok(ScheduleWake::NotDue { eligible_at_utc });
                }
                break;
            }
            if let TickDecision::Request { due_utc } = decision {
                requests.push(self.request(local, due_utc));
            }
            decisions.push(decision);
            next_cursor.push(tag);
            next_cursor.extend_from_slice(&eligible_at_utc.to_be_bytes());
        }
        let evaluation = TriggerEvaluation {
            trigger: self.trigger.into(),
            id: evaluation_id(revision, &next_cursor),
            expected_revision: revision,
            next_cursor,
            requests,
        };
        evaluation
            .validated_next_revision()
            .ok_or(Error("INVALID_SCHEDULE_EVALUATION"))?;
        Ok(ScheduleWake::Prepared(PreparedSchedulePage {
            first_period,
            decisions,
            evaluation,
        }))
    }

    fn request(&self, local: i64, due_utc: i64) -> TriggerRequest {
        let mut payload = SCHEDULE_REQUEST_PREFIX.to_vec();
        payload.extend_from_slice(&self.pin);
        payload.extend_from_slice(&local.to_be_bytes());
        payload.extend_from_slice(&due_utc.to_be_bytes());
        payload.extend_from_slice(self.target_digest.as_bytes());
        TriggerRequest {
            key: format!("{SCHEDULE_TICK_KEY_PREFIX}{local}"),
            payload,
        }
    }

    fn resume_period(
        &self,
        cursor: &TriggerCursor,
        observed_utc: i64,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<i64, Error> {
        let invalid = Error("INVALID_SCHEDULE_CURSOR");
        if cursor.revision == 0 && cursor.value.is_empty() {
            return Ok(self.range.first);
        }
        if cursor.revision <= 0 {
            return Err(invalid);
        }
        let (accepted_cut, start, entries) = self.page_fields(&cursor.value)?;
        charge(cursor.value.len() - CURSOR.len())?;
        let civil_hourly = matches!(self.cadence, CivilCadence::HourlyCivil { .. });
        let latest = self.latest_coalesced_period(start, accepted_cut, charge)?;
        let mut prior = None;
        for (index, entry) in entries.iter().enumerate() {
            let tag = entry[0];
            let instant = read_i64(&entry[1..]);
            let late = i128::from(accepted_cut) - i128::from(instant)
                > i128::from(self.range.max_lateness_seconds);
            let period = start + index as i64;
            let valid_tag = if civil_hourly || self.missed_tick_policy != MissedTickPolicy::CatchUp
            {
                let (_, decision) = self.period_decision(period, accepted_cut, charge)?;
                (tag, instant)
                    == self
                        .apply_missed_tick_policy(period, decision, accepted_cut, latest)
                        .entry()
            } else if self.cadence == CivilCadence::Hourly {
                instant == self.local_seconds(period)?
                    && matches!((tag, late), (1, true) | (2, false))
            } else if self.cadence.schedules(period) {
                matches!((tag, late), (0, _) | (1, true) | (2, false))
            } else {
                tag == 3
            };
            let out_of_order = prior.is_some_and(|(previous, previous_tag)| {
                instant < previous
                    || (instant == previous
                        && !(civil_hourly && previous_tag == 0 && matches!(tag, 1 | 2 | 4 | 5)))
            });
            if !valid_tag || instant > accepted_cut || out_of_order {
                return Err(invalid);
            }
            prior = Some((instant, tag));
        }
        if observed_utc < accepted_cut {
            return Err(Error("SCHEDULE_WAKE_REGRESSED"));
        }
        Ok(start + entries.len() as i64)
    }

    fn page_fields<'b>(&self, value: &'b [u8]) -> Result<(i64, i64, &'b [[u8; ENTRY]]), Error> {
        let invalid = Error("INVALID_SCHEDULE_CURSOR");
        let body = value.strip_prefix(CURSOR).ok_or(invalid)?;
        let (header, tail) = body.split_at_checked(HEADER).ok_or(invalid)?;
        let (entries, extra) = tail.as_chunks::<ENTRY>();
        if entries.is_empty() || entries.len() > MAX_TRIGGER_REQUESTS || !extra.is_empty() {
            return Err(invalid);
        }
        if header[..32] != self.pin {
            return Err(Error("SCHEDULE_PIN_MISMATCH"));
        }
        let cut = read_i64(&header[32..40]);
        let first = read_i64(&header[40..48]);
        let next = first.checked_add(entries.len() as i64).ok_or(invalid)?;
        if first < self.range.first || next - 1 > self.range.last {
            return Err(invalid);
        }
        Ok((cut, first, entries))
    }
}

fn read_i64(bytes: &[u8]) -> i64 {
    i64::from_be_bytes(bytes.try_into().expect("checked cursor layout"))
}
