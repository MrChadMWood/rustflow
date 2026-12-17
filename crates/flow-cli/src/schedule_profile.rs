//! Shared parser for the owner-private v1 schedule profile.
use crate::private_operator_config::{read_private_config, validate_private_database};
use flow_core::schedule::{
    CivilCadence, DailyCivilSchedule, DailyCivilSpec, HourlySpec, MissedTickPolicy,
};
use flow_model::{
    Error, Limits,
    calendar::PinnedCalendar,
    native_task::{Deployment, valid_digest, valid_key},
    native_trigger::{CatalogTaskCut, MAX_TRIGGER_REQUESTS},
};
use flow_store::schedule_wake::sqlite_schedule_discovery_limit;
use serde::Deserialize;
use std::path::{Path, PathBuf};

pub(super) const INVALID: Error = Error("INVALID_DAILY_OPERATOR_CONFIG");
const MAX_CONFIG: u64 = 64 * 1024;
const LIMITS: Limits = Limits {
    bytes: 16 * 1024,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    version: u8,
    pub(crate) native_db: PathBuf,
    pub(super) commands_dir: PathBuf,
    namespace: String,
    incarnation: String,
    pub(super) trigger: String,
    first_day: Option<i64>,
    last_day: Option<i64>,
    second_of_day: Option<u32>,
    first_hour: Option<i64>,
    last_hour: Option<i64>,
    second_of_hour: Option<u32>,
    max_lateness_seconds: u32,
    #[serde(default)]
    cadence: CivilCadence,
    #[serde(default)]
    missed_tick_policy: MissedTickPolicy,
    tzif: Vec<u8>,
    horizon_start_utc: i64,
    horizon_end_utc: i64,
    pub(crate) task: String,
    #[serde(default)]
    pub(super) definition: String,
    inputs: Option<String>,
    output_contract: Option<String>,
    pub(super) wake: Option<Wake>,
    empty_orders: Option<Orders>,
    batch_orders: Option<Orders>,
    registered_landing: Option<RegisteredLanding>,
    pub(crate) ordinary_root: Option<OrdinaryRoot>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RegisteredLanding {
    pub(crate) registry: PathBuf,
    pub(crate) workspace_id: String,
    pub(crate) space_revision: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrdinaryRoot {
    pub(crate) plan: PathBuf,
    pub(crate) retained_inputs: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Wake {
    pub(super) observed_utc: i64,
    page_days: Option<usize>,
    page_hours: Option<usize>,
    pub(super) after_revision: i64,
    pub(super) evaluation_limit: u32,
    // Optional for manual callers; a one-shot owner pins the revision at
    // designation time. This narrows the manual command, not its authority.
    pub(super) expected_cursor_revision: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Orders {
    pub(super) request_key: Option<String>,
    pub(super) snapshot: PathBuf,
    pub(super) snapshot_sha256: String,
    pub(super) expected_revision: i64,
    pub(super) after: u64,
    pub(super) through: u64,
    pub(super) schema_version: u8,
    pub(super) member: Option<Member>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Member {
    pub(super) sha256: String,
    pub(super) bytes: u64,
}

impl Orders {
    fn is_valid(&self) -> bool {
        self.snapshot.is_absolute()
            && valid_digest(&self.snapshot_sha256)
            && self.expected_revision >= 0
            && (self.expected_revision == 0) == (self.after == 0)
            && self.through > self.after
            && matches!(self.schema_version, 1 | 2)
    }
}

impl Wake {
    pub(super) fn page_periods(&self, cadence: CivilCadence) -> Result<usize, Error> {
        let periods = match (cadence.is_hourly(), self.page_days, self.page_hours) {
            (true, None, Some(hours)) => hours,
            (false, Some(days), None) => days,
            _ => return Err(INVALID),
        };
        if !(1..=MAX_TRIGGER_REQUESTS).contains(&periods)
            || self.after_revision < 0
            || !(1..=sqlite_schedule_discovery_limit(cadence)).contains(&self.evaluation_limit)
            || self
                .expected_cursor_revision
                .is_some_and(|revision| revision < 0)
        {
            return Err(INVALID);
        }
        Ok(periods)
    }
}

impl Config {
    #[allow(
        dead_code,
        reason = "the private provisioner selects no ordinary target route"
    )]
    pub(crate) fn has_target_pins(&self) -> bool {
        !self.definition.is_empty() && self.inputs.is_some() && self.output_contract.is_some()
    }

    pub(super) fn read(path: &Path, uid: u32) -> Result<Self, Error> {
        let config: Self = read_private_config(path, uid, MAX_CONFIG).map_err(|_| INVALID)?;
        let (first, last, _) = config.range()?;
        if config.version != 1
            || !valid_key(&config.namespace)
            || !valid_key(&config.incarnation)
            || config.tzif.len() > LIMITS.bytes
            || config.inputs.is_some() != config.output_contract.is_some()
            || (config.cadence != CivilCadence::Daily && config.ordinary_root.is_none())
            || (config.missed_tick_policy != MissedTickPolicy::CatchUp
                && config.ordinary_root.is_none())
            || (config.inputs.is_none()
                && config.request_key().is_none()
                && config.ordinary_root.is_none())
            || config.ordinary_root.as_ref().is_some_and(|root| {
                config.orders().is_some()
                    || !root.plan.is_absolute()
                    || !root.retained_inputs.is_absolute()
                    || !config.ordinary_discovery_covers_range(first, last)
            })
            || (config.request_key().is_some() && first != last)
            || (config.empty_orders.is_some() && config.batch_orders.is_some())
            || config.registered_landing.as_ref().is_some_and(|landing| {
                config.batch_orders.is_none()
                    || config.second_of_day != Some(0)
                    || !landing.registry.is_absolute()
                    || !flow_model::identity::is_event_id("workspace", &landing.workspace_id)
                    || flow_model::asset::content_ref(&landing.space_revision, "partition_space")
                        .is_err()
            })
            || config
                .empty_orders
                .as_ref()
                .is_some_and(|orders| !orders.is_valid() || orders.member.is_some())
            || config.batch_orders.as_ref().is_some_and(|orders| {
                !orders.is_valid()
                    || orders.request_key.is_none()
                    || !orders.member.as_ref().is_some_and(|member| {
                        valid_digest(&member.sha256) && (1..=4096).contains(&member.bytes)
                    })
            })
        {
            return Err(INVALID);
        }
        Ok(config)
    }

    pub(super) fn hourly(&self) -> bool {
        self.cadence.is_hourly()
    }

    pub(super) fn cadence(&self) -> CivilCadence {
        self.cadence
    }

    fn range(&self) -> Result<(i64, i64, u32), Error> {
        let days = (self.first_day, self.last_day, self.second_of_day);
        let hours = (self.first_hour, self.last_hour, self.second_of_hour);
        let empty = (None, None, None);
        let selected = if self.hourly() && days == empty {
            hours
        } else if !self.hourly() && hours == empty {
            days
        } else {
            return Err(INVALID);
        };
        let (Some(first), Some(last), Some(second)) = selected else {
            return Err(INVALID);
        };
        Ok((first, last, second))
    }

    fn ordinary_discovery_covers_range(&self, first: i64, last: i64) -> bool {
        let periods = i128::from(last) - i128::from(first) + 1;
        (1..=i128::from(sqlite_schedule_discovery_limit(self.cadence))).contains(&periods)
            && self.wake.as_ref().is_none_or(|wake| {
                // Each accepted page covers at least one period. The full
                // bounded scan must see the oldest pending page, even if
                // earlier wakes each settled only one period.
                wake.after_revision == 0 && i128::from(wake.evaluation_limit) >= periods
            })
    }

    pub(crate) fn request_key(&self) -> Option<&str> {
        self.orders()?.request_key.as_deref()
    }

    pub(crate) fn orders(&self) -> Option<&Orders> {
        self.empty_orders.as_ref().or(self.batch_orders.as_ref())
    }

    #[allow(
        dead_code,
        reason = "the private provisioner refuses all typed orders profiles"
    )]
    pub(crate) fn registered_landing(&self) -> Option<(&RegisteredLanding, i64)> {
        self.registered_landing.as_ref().zip(self.first_day)
    }

    pub(crate) fn validate_database(&self, uid: u32) -> Result<(), Error> {
        validate_private_database(&self.native_db, uid).map_err(|_| INVALID)
    }

    pub(crate) fn deployment(&self) -> Deployment {
        Deployment {
            namespace: self.namespace.clone(),
            incarnation: self.incarnation.clone(),
        }
    }

    pub(crate) fn calendar(
        &self,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PinnedCalendar, Error> {
        PinnedCalendar::from_tzif_with_future_rules(
            &self.tzif,
            self.horizon_start_utc,
            self.horizon_end_utc,
            LIMITS,
            charge,
        )
    }

    pub(crate) fn schedule<'a>(
        &'a self,
        calendar: &'a PinnedCalendar,
        derived: Option<CatalogTaskCut>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<DailyCivilSchedule<'a>, Error> {
        let target = if let Some(target) = derived {
            if self.task != target.task
                || ((!self.definition.is_empty() || self.ordinary_root.is_none())
                    && self.definition != target.definition)
                || self
                    .inputs
                    .as_ref()
                    .is_some_and(|pin| pin != &target.inputs)
                || self
                    .output_contract
                    .as_ref()
                    .is_some_and(|pin| pin != &target.output_contract)
            {
                return Err(INVALID);
            }
            target
        } else {
            CatalogTaskCut {
                task: self.task.clone(),
                definition: self.definition.clone(),
                inputs: self.inputs.clone().ok_or(INVALID)?,
                output_contract: self.output_contract.clone().ok_or(INVALID)?,
            }
        };
        let (first, last, second) = self.range()?;
        let schedule = if self.hourly() {
            DailyCivilSchedule::with_hourly_cadence(
                &self.trigger,
                HourlySpec {
                    first_hour: first,
                    last_hour: last,
                    second_of_hour: second,
                    max_lateness_seconds: self.max_lateness_seconds,
                },
                self.cadence,
                calendar,
                &target,
                LIMITS,
                charge,
            )?
        } else {
            DailyCivilSchedule::with_cadence(
                &self.trigger,
                DailyCivilSpec {
                    first_day: first,
                    last_day: last,
                    second_of_day: second,
                    max_lateness_seconds: self.max_lateness_seconds,
                },
                self.cadence,
                calendar,
                &target,
                LIMITS,
                charge,
            )?
        };
        let schedule = schedule.with_missed_tick_policy(self.missed_tick_policy);
        if let Some(key) = self.request_key() {
            schedule.occurrence_request(key, charge)?;
        }
        Ok(schedule)
    }
}
