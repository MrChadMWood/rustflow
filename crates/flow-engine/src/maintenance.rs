//! Engine maintenance: the deployment's own housekeeping as claimable jobs.
//!
//! A maintenance job is not a task. It has no plan, revision, body or
//! value, it cannot be cancelled with a run, and no submitted plan can name
//! one. What it shares with a task attempt is the authority: one store, the
//! database clock, worker incarnations, a lease and a monotonic epoch per
//! job, and the refusal of every command whose fence is not the current
//! one. One `maintenance_job` row per duty is updated in place, so running
//! a duty adds no history of its own.
//!
//! ```text
//! claim_maintenance ──► (renew_maintenance)* ──► complete_maintenance
//!  epoch + 1, lease       fence, lease             fence, one bounded step
//! ```
//!
//! A step is bounded by [`MaintenanceSettings::batch`] and rolls forward
//! only: it continues from the job's cursor, and a step that leaves work
//! makes the job due again at once. A lease that ends needs no recovery:
//! the next claim takes a higher epoch and continues from the cursor, and
//! the late completion of the earlier epoch is refused as `Stale`.
//!
//! A worker claims a job only if its roles hold the job's kind
//! ([`refusal`]): `maintenance`, the kind's family (`retention` for
//! `workers.reap`) or `maintenance:KIND`. Every worker holds every role by
//! default; with [`MaintenanceSettings::strict`] only a worker that declared
//! its roles claims maintenance.
//!
//! Every kind of the deployment's housekeeping has its job row from
//! initialization ([`MaintenanceKind::ALL`]). A kind whose step this build
//! does not have ([`MaintenanceKind::implemented`]) is never claimed, and
//! `retention.runs` is claimed only while it has something to do: a run
//! retention policy with an explicit rule, or a run still expiring
//! ([`crate::retention`]).
//!
//! `catalog.export` is a step the worker performs outside the store
//! ([`crate::catalog`]): the claim carries the applied settings, the worker
//! publishes and reports the result under the fence
//! ([`Engine::complete_external_maintenance`]), and it is due only while a
//! catalog destination is applied. `lineage.emit` is the same kind of
//! step ([`crate::lineage`]), due only while a lineage destination is
//! applied, and so is `history.export` ([`crate::history`]), due only
//! while a history destination is applied. `lineage.import`
//! ([`crate::lineage_import`]) is due only while the applied project
//! declares `lineage.imports`; it reads them as observations and writes no
//! task state.
//!
//! `workers.reap` deletes worker registrations that are drained or unseen
//! for [`MaintenanceSettings::worker_idle_ms`] and that no attempt names
//! and no domain owns. The schema's delete guard on `worker` refuses any
//! other delete, in the database, on every backend.

use crate::catalog::{CatalogExport, DEFAULT_CATALOG_INTERVAL_MS};
use crate::eligibility::WorkerProfile;
use crate::history::{DEFAULT_HISTORY_INTERVAL_MS, HistoryExport};
use crate::lineage::{DEFAULT_LINEAGE_INTERVAL_MS, LineageEmit};
use crate::lineage_import::LineageImports;
use crate::*;

/// Default age after which an unseen, unreferenced registration is reaped.
pub const DEFAULT_WORKER_IDLE_MS: i64 = 24 * 60 * 60 * 1000;
/// Default bound on the rows one maintenance step examines.
pub const DEFAULT_MAINTENANCE_BATCH: u32 = 256;
/// Longest interval between two completed `workers.reap` steps.
pub const MAX_REAP_INTERVAL_MS: i64 = 60 * 60 * 1000;
/// Most steps one dry run of a maintenance kind rehearses
/// ([`Engine::rehearse_maintenance`]).
pub const MAX_REHEARSAL_STEPS: usize = 100_000;
/// Longest failure message an external step records.
pub const MAX_EXTERNAL_ERROR_BYTES: usize = 1024;
/// Default interval between two `retention.runs` passes that found nothing
/// more to do.
pub const DEFAULT_RETENTION_INTERVAL_MS: i64 = 15 * 60 * 1000;

/// What maintenance does and how much at a time. Compiled defaults until
/// deployment settings supply them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenanceSettings {
    /// A registration unseen this long, and unreferenced, is reaped.
    pub worker_idle_ms: i64,
    /// Rows one step examines, or deletes (`maintenance.max-items`).
    pub batch: u32,
    /// How long after a finished `retention.runs` pass it is due again.
    pub retention_interval_ms: i64,
    /// `catalog.export`: the shortest time between two probes of a resident
    /// worker, and how long after a failed step the job is due again.
    pub catalog_interval_ms: i64,
    /// `lineage.emit` and `lineage.import`: the shortest time between two
    /// probes of a resident worker, and how long after a failed step the
    /// job is due again.
    pub lineage_interval_ms: i64,
    /// `history.export`: the shortest time between two probes of a
    /// resident worker, and how long after a failed step the job is due
    /// again.
    pub history_interval_ms: i64,
    /// `artifacts.sweep`: how long after a finished pass it is due again,
    /// and the least time an object stays condemned before it is deleted.
    pub sweep_interval_ms: i64,
    /// `maintenance.strict`: a worker holding its roles only by default
    /// claims no maintenance job; it must declare a role that holds it.
    pub strict: bool,
}

impl Default for MaintenanceSettings {
    fn default() -> Self {
        Self {
            worker_idle_ms: DEFAULT_WORKER_IDLE_MS,
            batch: DEFAULT_MAINTENANCE_BATCH,
            retention_interval_ms: DEFAULT_RETENTION_INTERVAL_MS,
            catalog_interval_ms: DEFAULT_CATALOG_INTERVAL_MS,
            lineage_interval_ms: DEFAULT_LINEAGE_INTERVAL_MS,
            history_interval_ms: DEFAULT_HISTORY_INTERVAL_MS,
            sweep_interval_ms: crate::values::DEFAULT_SWEEP_INTERVAL_MS,
            strict: false,
        }
    }
}

/// Why a worker may not claim a maintenance job of a kind. Stable codes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaintenanceRefusal {
    /// Its roles do not hold the kind.
    RoleNotHeld,
    /// `maintenance.strict` is on and the worker declared no roles.
    StrictUndeclared,
    /// Its profile declares `destinations` and does not list the job's
    /// destination.
    DestinationNotHeld,
    /// Its capability document is unreadable or missing.
    Capability(String),
}

impl MaintenanceRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::RoleNotHeld => "role_not_held",
            Self::StrictUndeclared => "strict_requires_declared_role",
            Self::DestinationNotHeld => "destination_not_held",
            Self::Capability(_) => "capability",
        }
    }

    pub fn detail(&self) -> Option<&str> {
        match self {
            Self::Capability(detail) => Some(detail),
            _ => None,
        }
    }
}

/// The role guard of a maintenance claim: `None` when a worker with this
/// profile may claim jobs of `kind`.
pub fn refusal(
    profile: &std::result::Result<WorkerProfile, String>,
    settings: &MaintenanceSettings,
    kind: MaintenanceKind,
) -> Option<MaintenanceRefusal> {
    match profile {
        Err(error) => Some(MaintenanceRefusal::Capability(error.clone())),
        Ok(profile) if !profile.roles.maintenance(kind) => Some(MaintenanceRefusal::RoleNotHeld),
        Ok(profile) if settings.strict && !profile.roles.is_declared() => {
            Some(MaintenanceRefusal::StrictUndeclared)
        }
        Ok(_) => None,
    }
}

/// The role guard for every maintenance kind, in kind order.
pub fn refusals(
    profile: &std::result::Result<WorkerProfile, String>,
    settings: &MaintenanceSettings,
) -> Vec<(MaintenanceKind, Option<MaintenanceRefusal>)> {
    MaintenanceKind::ALL
        .iter()
        .map(|kind| (*kind, refusal(profile, settings, *kind)))
        .collect()
}

impl MaintenanceSettings {
    /// `last_seen_at_ms` is written at most once per this interval, so an
    /// idle poll is not a write. An eighth of the idle age keeps every live
    /// worker well inside it.
    pub fn seen_resolution_ms(&self) -> i64 {
        (self.worker_idle_ms / 8).max(1)
    }

    /// How long after a finished step a job is due again.
    pub fn interval_ms(&self, kind: MaintenanceKind) -> i64 {
        match kind {
            MaintenanceKind::WorkersReap => {
                (self.worker_idle_ms / 4).clamp(1, MAX_REAP_INTERVAL_MS)
            }
            MaintenanceKind::RetentionRuns
            | MaintenanceKind::RetentionValues
            | MaintenanceKind::RetentionAutomation => self.retention_interval_ms,
            MaintenanceKind::CatalogExport => self.catalog_interval_ms,
            MaintenanceKind::ArtifactsSweep => self.sweep_interval_ms,
            MaintenanceKind::LineageEmit | MaintenanceKind::LineageImport => {
                self.lineage_interval_ms
            }
            MaintenanceKind::HistoryExport => self.history_interval_ms,
            // Never due: no step yet.
            MaintenanceKind::ContractsGenerate | MaintenanceKind::HistoryCompact => {
                MAX_REAP_INTERVAL_MS
            }
        }
    }

    fn valid(&self) -> bool {
        self.worker_idle_ms > 0
            && self.retention_interval_ms > 0
            && self.catalog_interval_ms > 0
            && self.lineage_interval_ms > 0
            && self.history_interval_ms > 0
            && self.sweep_interval_ms > 0
            && (1..=MAX_DISCOVERY_PAGE).contains(&self.batch)
    }
}

/// The fence of one claim of one maintenance job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceFence {
    pub deployment: Deployment,
    pub kind: MaintenanceKind,
    pub scope: String,
    pub worker_incarnation: String,
    pub epoch: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceClaim {
    pub fence: MaintenanceFence,
    pub lease_until_ms: i64,
    /// Where this step continues.
    pub cursor: Option<String>,
    /// How long the job had been due when it was claimed.
    pub overdue_ms: i64,
    /// For `catalog.export`: what to publish, read in the claim
    /// transaction.
    pub catalog: Option<CatalogExport>,
    /// For `lineage.emit`: what to emit, read in the claim transaction.
    pub lineage: Option<LineageEmit>,
    /// For `history.export`: where to export, read in the claim
    /// transaction.
    pub history: Option<HistoryExport>,
    /// For `lineage.import`: what to read, read in the claim transaction.
    pub imports: Option<LineageImports>,
}

/// What one completed step did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceStep {
    pub kind: MaintenanceKind,
    pub epoch: i64,
    /// Items removed or produced, in key order.
    pub items: Vec<String>,
    /// Work remains after the cursor: the job is due again at once.
    pub more: bool,
    pub due_at_ms: i64,
}

/// Every maintenance job and the backend clock they were read at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceStatus {
    pub now_ms: i64,
    pub jobs: Vec<MaintenanceJobRow>,
    /// Whether `retention.runs` has work: the applied policy sets a rule or
    /// a run is expiring ([`crate::retention::due`]).
    pub retention_due: bool,
    /// Whether `retention.values` has work: the applied value policy sets
    /// a rule ([`crate::values`]).
    pub values_due: bool,
    /// Whether `retention.automation` has work: the applied automation
    /// policy sets a rule ([`crate::automation::retention`]).
    pub automation_due: bool,
    /// Whether `artifacts.sweep` runs: `retention.orphans.sweep` is set.
    pub sweep_due: bool,
    /// The applied catalog export: `catalog.export` has work only while
    /// it is `Some` ([`crate::catalog`]).
    pub catalog: Option<CatalogExport>,
    /// The applied lineage emission: `lineage.emit` has work only while it
    /// is `Some` ([`crate::lineage`]).
    pub lineage: Option<LineageEmit>,
    /// The applied history export: `history.export` has work only while it
    /// is `Some` ([`crate::history`]).
    pub history: Option<HistoryExport>,
    /// The applied imports: `lineage.import` has work only while they are
    /// `Some` ([`crate::lineage_import`]).
    pub imports: Option<LineageImports>,
}

impl MaintenanceStatus {
    /// Due now and of a kind this build performs that has work: what a
    /// claim would consider, whoever holds the lease.
    pub fn due(&self, job: &MaintenanceJobRow) -> bool {
        self.has_work(job) && job.due_at_ms <= self.now_ms
    }

    /// Of a kind this build performs and with work, whenever it is due.
    pub fn has_work(&self, job: &MaintenanceJobRow) -> bool {
        job.kind.implemented()
            && (job.kind != MaintenanceKind::RetentionRuns || self.retention_due)
            && (job.kind != MaintenanceKind::RetentionValues || self.values_due)
            && (job.kind != MaintenanceKind::RetentionAutomation || self.automation_due)
            && (job.kind != MaintenanceKind::ArtifactsSweep || self.sweep_due)
            && (job.kind != MaintenanceKind::CatalogExport || self.catalog.is_some())
            && (job.kind != MaintenanceKind::LineageEmit || self.lineage.is_some())
            && (job.kind != MaintenanceKind::HistoryExport || self.history.is_some())
            && (job.kind != MaintenanceKind::LineageImport || self.imports.is_some())
    }

    /// Due ([`Self::due`]) and not leased by anyone.
    pub fn claimable(&self, job: &MaintenanceJobRow) -> bool {
        self.due(job) && claimable(job, self.now_ms)
    }
}

fn claimable(job: &MaintenanceJobRow, now_ms: i64) -> bool {
    job.due_at_ms <= now_ms
        && (job.state == MaintenanceState::Idle || job.lease_until_ms.is_none_or(|at| at <= now_ms))
}

/// The write that records `worker` as seen at `now_ms`, when its stored
/// time is at least one resolution old: an idle poll is not a write.
pub(crate) fn seen(
    settings: &MaintenanceSettings,
    worker: Option<&WorkerRow>,
    now_ms: i64,
) -> Option<Mutation> {
    let resolution = settings.seen_resolution_ms();
    worker
        .filter(|row| now_ms - row.last_seen_at_ms >= resolution)
        .map(|row| Mutation::TouchWorker {
            incarnation: row.incarnation.clone(),
            at_ms: now_ms,
        })
}

/// The most overdue claimable job among `kinds`. A kind this build has no
/// step for is never picked.
pub fn pick<'a>(
    jobs: &'a [MaintenanceJobRow],
    kinds: &[MaintenanceKind],
    now_ms: i64,
) -> Option<&'a MaintenanceJobRow> {
    jobs.iter()
        .filter(|job| job.kind.implemented() && kinds.contains(&job.kind))
        .filter(|job| claimable(job, now_ms))
        .min_by(|a, b| (a.due_at_ms, a.kind, &a.scope).cmp(&(b.due_at_ms, b.kind, &b.scope)))
}

/// The job `fence` names while it holds the lease, read in `tx`.
pub(crate) fn live_job<T: Tx + ?Sized>(
    tx: &mut T,
    fence: &MaintenanceFence,
    now_ms: i64,
) -> Result<MaintenanceJobRow> {
    let jobs = tx.load_maintenance()?;
    Ok(live(&jobs, fence, now_ms)?.clone())
}

/// The job a fence names, while that fence holds its lease.
fn live<'a>(
    jobs: &'a [MaintenanceJobRow],
    fence: &MaintenanceFence,
    now_ms: i64,
) -> std::result::Result<&'a MaintenanceJobRow, Rejection> {
    jobs.iter()
        .find(|job| job.kind == fence.kind && job.scope == fence.scope)
        .filter(|job| {
            job.state == MaintenanceState::Leased
                && job.epoch == fence.epoch
                && job.owner.as_deref() == Some(fence.worker_incarnation.as_str())
                && job.lease_until_ms.is_some_and(|at| at > now_ms)
        })
        .ok_or(Rejection::Stale)
}

/// The `workers.reap` decision over one page of unreferenced workers.
/// Returns the incarnations to delete and the cursor after the page.
pub fn reapable(
    page: &[WorkerRow],
    reaper: &str,
    settings: &MaintenanceSettings,
    now_ms: i64,
) -> (Vec<String>, Option<String>) {
    let removed = page
        .iter()
        .filter(|worker| worker.incarnation != reaper)
        .filter(|worker| {
            worker.drain_requested_at_ms.is_some()
                || now_ms - worker.last_seen_at_ms >= settings.worker_idle_ms
        })
        .map(|worker| worker.incarnation.clone())
        .collect();
    let more = page.len() >= settings.batch as usize;
    let cursor = more
        .then(|| page.last().map(|worker| worker.incarnation.clone()))
        .flatten();
    (removed, cursor)
}

impl<S: Store> Engine<S> {
    /// The settings maintenance and `last_seen_at_ms` use.
    pub fn maintenance_settings(&self) -> &MaintenanceSettings {
        &self.maintenance
    }

    /// Replace the maintenance settings of this handle.
    pub fn set_maintenance(&mut self, settings: MaintenanceSettings) -> Result<()> {
        require(settings.valid())?;
        self.maintenance = settings;
        Ok(())
    }

    /// Every maintenance job, from one read. Takes no lock.
    pub fn maintenance(&mut self) -> Result<MaintenanceStatus> {
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let jobs = tx.load_maintenance()?;
        let retention_due = crate::retention::due(&mut tx)?;
        let values_due = crate::values::values_due(&mut tx)?;
        let automation_due = crate::automation::retention::due(&mut tx)?;
        let sweep_due = crate::values::sweep_due(&mut tx)?;
        let catalog = crate::catalog::applied(&mut tx)?;
        let lineage = crate::lineage::applied(&mut tx)?;
        let history = crate::history::applied(&mut tx)?;
        let imports = crate::lineage_import::applied(&mut tx)?;
        Ok(MaintenanceStatus {
            now_ms,
            jobs,
            retention_due,
            values_due,
            automation_due,
            sweep_due,
            catalog,
            lineage,
            history,
            imports,
        })
    }

    /// Lease the most overdue due job of `kinds` to `worker`, or nothing.
    /// A worker that is not registered, is draining or exited claims nothing, as
    /// guard 1 refuses it a task, and it claims only kinds its accepted
    /// capability's roles hold ([`refusal`]). The claim raises the job's
    /// epoch and commits before any work.
    pub fn claim_maintenance(
        &mut self,
        worker: &str,
        kinds: &[MaintenanceKind],
        lease_ms: u32,
    ) -> Result<Option<MaintenanceClaim>> {
        require(valid_key(worker) && (1..=MAX_LEASE_MS).contains(&lease_ms))?;
        if kinds.is_empty() {
            return Ok(None);
        }
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let Some(registered) = tx.load_worker(worker)? else {
            return Ok(None);
        };
        if registered.drain_requested_at_ms.is_some()
            || registered.exited_at_ms.is_some()
            || registered.deployment_incarnation != row.incarnation
        {
            return Ok(None);
        }
        let profile = tx
            .load_capability(&registered.capability_revision)?
            .map_or(Err("capability revision is not stored".to_owned()), |doc| {
                WorkerProfile::parse(&doc)
            });
        let settings = self.maintenance;
        let mut held: Vec<MaintenanceKind> = kinds
            .iter()
            .copied()
            .filter(|kind| kind.implemented() && refusal(&profile, &settings, *kind).is_none())
            .collect();
        if held.contains(&MaintenanceKind::RetentionRuns) && !crate::retention::due(&mut tx)? {
            held.retain(|kind| *kind != MaintenanceKind::RetentionRuns);
        }
        if held.contains(&MaintenanceKind::RetentionValues) && !crate::values::values_due(&mut tx)?
        {
            held.retain(|kind| *kind != MaintenanceKind::RetentionValues);
        }
        if held.contains(&MaintenanceKind::RetentionAutomation)
            && !crate::automation::retention::due(&mut tx)?
        {
            held.retain(|kind| *kind != MaintenanceKind::RetentionAutomation);
        }
        if held.contains(&MaintenanceKind::ArtifactsSweep) && !crate::values::sweep_due(&mut tx)? {
            held.retain(|kind| *kind != MaintenanceKind::ArtifactsSweep);
        }
        let mut catalog = None;
        if held.contains(&MaintenanceKind::CatalogExport) {
            catalog = crate::catalog::applied(&mut tx)?.filter(|export| {
                profile.as_ref().is_ok_and(|profile| {
                    crate::catalog::destination_refusal(profile, export).is_none()
                })
            });
            if catalog.is_none() {
                held.retain(|kind| *kind != MaintenanceKind::CatalogExport);
            }
        }
        let mut lineage = None;
        if held.contains(&MaintenanceKind::LineageEmit) {
            lineage = crate::lineage::applied(&mut tx)?.filter(|emit| {
                profile.as_ref().is_ok_and(|profile| {
                    crate::lineage::destination_refusal(profile, emit).is_none()
                })
            });
            if lineage.is_none() {
                held.retain(|kind| *kind != MaintenanceKind::LineageEmit);
            }
        }
        let mut history = None;
        if held.contains(&MaintenanceKind::HistoryExport) {
            history = crate::history::applied(&mut tx)?.filter(|export| {
                profile.as_ref().is_ok_and(|profile| {
                    crate::history::destination_refusal(profile, export).is_none()
                })
            });
            if history.is_none() {
                held.retain(|kind| *kind != MaintenanceKind::HistoryExport);
            }
        }
        let mut imports = None;
        if held.contains(&MaintenanceKind::LineageImport) {
            imports = crate::lineage_import::applied(&mut tx)?;
            if imports.is_none() {
                held.retain(|kind| *kind != MaintenanceKind::LineageImport);
            }
        }
        let jobs = tx.load_maintenance()?;
        let Some(job) = pick(&jobs, &held, now_ms) else {
            return Ok(None);
        };
        let lease_until_ms = now_ms + i64::from(lease_ms);
        let claimed = MaintenanceJobRow {
            state: MaintenanceState::Leased,
            epoch: job.epoch + 1,
            owner: Some(worker.to_owned()),
            lease_until_ms: Some(lease_until_ms),
            changed_at_ms: now_ms,
            ..job.clone()
        };
        let claim = MaintenanceClaim {
            fence: MaintenanceFence {
                deployment: self.deployment.clone(),
                kind: job.kind,
                scope: job.scope.clone(),
                worker_incarnation: worker.to_owned(),
                epoch: claimed.epoch,
            },
            lease_until_ms,
            cursor: job.cursor.clone(),
            overdue_ms: now_ms - job.due_at_ms,
            catalog: catalog.filter(|_| job.kind == MaintenanceKind::CatalogExport),
            lineage: lineage.filter(|_| job.kind == MaintenanceKind::LineageEmit),
            history: history.filter(|_| job.kind == MaintenanceKind::HistoryExport),
            imports: imports.filter(|_| job.kind == MaintenanceKind::LineageImport),
        };
        tx.apply(vec![Mutation::UpdateMaintenanceJob {
            expect_epoch: job.epoch,
            row: claimed,
        }])?;
        committed(tx)?;
        Ok(Some(claim))
    }

    /// Extend the lease of the current maintenance fence. Returns its end.
    pub fn renew_maintenance(&mut self, fence: &MaintenanceFence, lease_ms: u32) -> Result<i64> {
        require(self.valid_fence(fence) && (1..=MAX_LEASE_MS).contains(&lease_ms))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let jobs = tx.load_maintenance()?;
        let job = live(&jobs, fence, now_ms)?;
        let lease_until_ms = job
            .lease_until_ms
            .unwrap_or(now_ms)
            .max(now_ms + i64::from(lease_ms));
        tx.apply(vec![Mutation::UpdateMaintenanceJob {
            expect_epoch: job.epoch,
            row: MaintenanceJobRow {
                lease_until_ms: Some(lease_until_ms),
                changed_at_ms: now_ms,
                ..job.clone()
            },
        }])?;
        committed(tx)?;
        Ok(lease_until_ms)
    }

    /// Perform one bounded step of the fenced job and release its lease, in
    /// one transaction, or refuse a fence that no longer holds the lease
    /// (`Stale`) with nothing written. On [`Error::CommitUnknown`] the step
    /// may or may not have taken effect; every step is safe to repeat under
    /// a later claim.
    pub fn complete_maintenance(&mut self, fence: &MaintenanceFence) -> Result<MaintenanceStep> {
        require(self.valid_fence(fence) && !fence.kind.external())?;
        let mut tx = self.store.begin(Intent::Write)?;
        // Exclusive: a domain assignment or a claim cannot name a worker
        // between this step's read and its deletes.
        let (row, now_ms) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        let jobs = tx.load_maintenance()?;
        let job = live(&jobs, fence, now_ms)?.clone();
        let settings = self.maintenance;
        let (items, cursor, more, mut mutations) = match job.kind {
            MaintenanceKind::WorkersReap => {
                let page = tx.load_unreferenced_workers(job.cursor.as_deref(), settings.batch)?;
                let (items, cursor) = reapable(&page, &fence.worker_incarnation, &settings, now_ms);
                let mutations = items
                    .iter()
                    .map(|incarnation| Mutation::DeleteWorker {
                        incarnation: incarnation.clone(),
                    })
                    .collect();
                let more = cursor.is_some();
                (items, cursor, more, mutations)
            }
            MaintenanceKind::RetentionRuns => {
                let step =
                    crate::retention::step(&mut tx, &settings, job.cursor.as_deref(), now_ms)?;
                (step.items, step.cursor, step.more, step.mutations)
            }
            MaintenanceKind::RetentionValues => {
                let step = crate::values::step(&mut tx, &settings, job.cursor.as_deref(), now_ms)?;
                (step.items, step.cursor, step.more, step.mutations)
            }
            MaintenanceKind::RetentionAutomation => {
                let step = crate::automation::retention::step(
                    &mut tx,
                    &settings,
                    job.cursor.as_deref(),
                    now_ms,
                )?;
                (step.items, step.cursor, step.more, step.mutations)
            }
            // An external step is reported by `complete_external_maintenance`;
            // `pick` never leases a kind without a step.
            _ => return Err(Rejection::Stale.into()),
        };
        let due_at_ms = if more {
            now_ms
        } else {
            now_ms + settings.interval_ms(job.kind)
        };
        let count = items.len() as i64;
        mutations.push(Mutation::UpdateMaintenanceJob {
            expect_epoch: job.epoch,
            row: MaintenanceJobRow {
                state: MaintenanceState::Idle,
                owner: None,
                lease_until_ms: None,
                due_at_ms,
                cursor,
                last_success_at_ms: Some(now_ms),
                last_items: count,
                total_items: job.total_items + count,
                last_error: None,
                changed_at_ms: now_ms,
                ..job.clone()
            },
        });
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(MaintenanceStep {
            kind: job.kind,
            epoch: job.epoch,
            items,
            more,
            due_at_ms,
        })
    }

    /// Report the outcome of one external step ([`MaintenanceKind::external`])
    /// the worker performed under `fence`, and release the lease, in one
    /// transaction; a fence that no longer holds the lease is refused
    /// (`Stale`) with nothing written. `Ok(items)` records what the step
    /// produced (for `catalog.export`, the generations it published, none
    /// when the export was unchanged); `Err(message)` records the failure
    /// as `last_error`. After a success the job is due again at once: the
    /// worker decides, read-only, whether a next step would change anything
    /// before it claims one. After a failure it is due again after the
    /// kind's interval. A stopped step leaves nothing behind its fence and
    /// is simply taken again under a later claim.
    pub fn complete_external_maintenance(
        &mut self,
        fence: &MaintenanceFence,
        outcome: std::result::Result<Vec<String>, String>,
    ) -> Result<MaintenanceStep> {
        require(self.valid_fence(fence) && fence.kind.external())?;
        if let Err(message) = &outcome {
            require(!message.is_empty() && message.len() <= MAX_EXTERNAL_ERROR_BYTES)?;
        }
        if let Ok(items) = &outcome {
            require(
                items.len() <= MAX_DISCOVERY_PAGE as usize && items.iter().all(|i| valid_key(i)),
            )?;
        }
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let jobs = tx.load_maintenance()?;
        let job = live(&jobs, fence, now_ms)?.clone();
        // A sweep pass records its own position (`sweep_page`); at the end
        // of a pass the next is an interval away.
        let sweep = job.kind == MaintenanceKind::ArtifactsSweep;
        let due_at_ms = match outcome {
            Ok(_) if sweep && job.cursor.is_none() => {
                now_ms + self.maintenance.interval_ms(job.kind)
            }
            Ok(_) => now_ms,
            Err(_) => now_ms + self.maintenance.interval_ms(job.kind),
        };
        let (items, error) = match outcome {
            Ok(items) => (items, None),
            Err(message) => (Vec::new(), Some(message)),
        };
        let count = items.len() as i64;
        let succeeded = error.is_none();
        let row = MaintenanceJobRow {
            state: MaintenanceState::Idle,
            owner: None,
            lease_until_ms: None,
            due_at_ms,
            cursor: if sweep {
                job.cursor.clone()
            } else {
                items.last().cloned().or(job.cursor.clone())
            },
            last_success_at_ms: if succeeded {
                Some(now_ms)
            } else {
                job.last_success_at_ms
            },
            last_items: count,
            total_items: job.total_items + count,
            last_error: error,
            changed_at_ms: now_ms,
            ..job.clone()
        };
        tx.apply(vec![Mutation::UpdateMaintenanceJob {
            expect_epoch: job.epoch,
            row,
        }])?;
        committed(tx)?;
        Ok(MaintenanceStep {
            kind: job.kind,
            epoch: job.epoch,
            items,
            more: false,
            due_at_ms,
        })
    }

    /// Make the idle jobs of `kinds` that have work due now, so the next
    /// claim takes them whatever their interval (`rflow maintenance run`).
    /// A leased job, a kind without a step, a kind with nothing to do and
    /// a job already due are left as they are. Returns the kinds made due.
    pub fn due_now(&mut self, kinds: &[MaintenanceKind]) -> Result<Vec<MaintenanceKind>> {
        let status = self.maintenance()?;
        let later: Vec<&MaintenanceJobRow> = status
            .jobs
            .iter()
            .filter(|job| {
                kinds.contains(&job.kind) && job.due_at_ms > status.now_ms && status.has_work(job)
            })
            .collect();
        if later.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let jobs = tx.load_maintenance()?;
        let mut made = Vec::new();
        let mut mutations = Vec::new();
        for job in jobs.iter().filter(|job| {
            later
                .iter()
                .any(|seen| seen.kind == job.kind && seen.scope == job.scope)
        }) {
            let idle = job.state == MaintenanceState::Idle
                || job.lease_until_ms.is_none_or(|at| at <= now_ms);
            if !idle || job.due_at_ms <= now_ms {
                continue;
            }
            mutations.push(Mutation::UpdateMaintenanceJob {
                expect_epoch: job.epoch,
                row: MaintenanceJobRow {
                    due_at_ms: now_ms,
                    changed_at_ms: now_ms,
                    ..job.clone()
                },
            });
            made.push(job.kind);
        }
        if mutations.is_empty() {
            return Ok(made);
        }
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(made)
    }

    /// What every step of `kind` (`workers.reap`, `retention.runs`,
    /// `retention.values` or `retention.automation`) would remove now, from the job's cursor until
    /// it has nothing left, without writing anything: each step is applied
    /// in one transaction that is rolled back (`rflow maintenance run
    /// --dry-run`). Every guard of the real steps holds, the schema's
    /// delete guards included. `None` for a kind whose step is done
    /// outside the store. The second value is true when the rehearsal
    /// stopped after [`MAX_REHEARSAL_STEPS`] steps with work left.
    pub fn rehearse_maintenance(
        &mut self,
        kind: MaintenanceKind,
    ) -> Result<Option<(Vec<String>, bool)>> {
        if !kind.implemented() || kind.external() {
            return Ok(None);
        }
        let settings = self.maintenance;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        let mut cursor = tx
            .load_maintenance()?
            .into_iter()
            .find(|job| job.kind == kind && job.scope == MAINTENANCE_SCOPE)
            .and_then(|job| job.cursor);
        let mut items = Vec::new();
        for _ in 0..MAX_REHEARSAL_STEPS {
            let (step_items, next, more, mutations) = match kind {
                MaintenanceKind::WorkersReap => {
                    let page = tx.load_unreferenced_workers(cursor.as_deref(), settings.batch)?;
                    // No worker reaps here: none is spared as the reaper.
                    let (removed, next) = reapable(&page, "", &settings, now_ms);
                    let mutations = removed
                        .iter()
                        .map(|incarnation| Mutation::DeleteWorker {
                            incarnation: incarnation.clone(),
                        })
                        .collect();
                    let more = next.is_some();
                    (removed, next, more, mutations)
                }
                MaintenanceKind::RetentionRuns => {
                    if !crate::retention::due(&mut tx)? {
                        return Ok(Some((items, false)));
                    }
                    let step =
                        crate::retention::step(&mut tx, &settings, cursor.as_deref(), now_ms)?;
                    (step.items, step.cursor, step.more, step.mutations)
                }
                MaintenanceKind::RetentionValues => {
                    if !crate::values::values_due(&mut tx)? {
                        return Ok(Some((items, false)));
                    }
                    let step = crate::values::step(&mut tx, &settings, cursor.as_deref(), now_ms)?;
                    (step.items, step.cursor, step.more, step.mutations)
                }
                MaintenanceKind::RetentionAutomation => {
                    if !crate::automation::retention::due(&mut tx)? {
                        return Ok(Some((items, false)));
                    }
                    let step = crate::automation::retention::step(
                        &mut tx,
                        &settings,
                        cursor.as_deref(),
                        now_ms,
                    )?;
                    (step.items, step.cursor, step.more, step.mutations)
                }
                _ => return Ok(None),
            };
            items.extend(step_items);
            tx.apply(mutations)?;
            if !more {
                // Dropped: nothing of the rehearsal is kept.
                return Ok(Some((items, false)));
            }
            cursor = next;
        }
        Ok(Some((items, true)))
    }

    pub(crate) fn valid_fence(&self, fence: &MaintenanceFence) -> bool {
        fence.epoch > 0
            && valid_key(&fence.worker_incarnation)
            && fence.scope == MAINTENANCE_SCOPE
            && fence.deployment == self.deployment
    }
}
