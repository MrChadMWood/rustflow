//! Dedicated Unix-socket owners for ordinary scalar and placed execution.

use super::{
    CohortMember, Error, Graph, Mode, ObjectPreflight, ObjectStore, OwnedObjectStore, Plan,
    Preparation, Publication, Result, Workers,
    admission::{Limits, LocalAdmission},
    all_succeeded, artifact_store,
    child::LEASE_MS,
    lease::{
        Window,
        postgres::{CONTROL_FDS, EXCHANGE_BUDGET, ReservedControl},
    },
    placement, postgres_cohort, preflight_objects, report, run_postgres_workers,
    store::SocketEndpoint,
};
use flow_model::{
    native_task::{
        Admission, Completion, Deployment, Fence, InvocationId, LossPolicy, ReadyPage, Receipt,
        Rejection,
    },
    preview_submission::{PreviewBudgets, PreviewSubmission},
    result_bundle::{NamedReturnBundle, ResultBundle},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::local_preview::{DeferralWork, PreviewRerun, TaskSnapshot},
};
use flow_store_postgres::{
    DomainGrant, Error as PgError, OwnedPlacement, PostgresTasks,
    owned_control::{Acceptance, Control, PreviewSchedule},
};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{Arc, atomic::AtomicBool},
    time::{Duration, Instant},
};
use tokio_postgres::Config;

const PLAN_BUDGET: Duration = Duration::from_secs(5);

pub(super) struct Cohort {
    launcher: Control,
    pub(super) workers: Vec<Worker>,
    route: Route,
    completed: Option<Vec<TaskSnapshot>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Route {
    Scalar,
    Bytes,
    PlacedScalar,
    PlacedCheckpoint,
    Json {
        placed: bool,
    },
    /// Operator-approved ordinary runs in one shared local database.
    Approved,
}

pub(super) fn run_owned(
    endpoint: &SocketEndpoint,
    python: &Path,
    mode: Mode,
    (graph, plan, artifact_root): (&Graph<'_>, &Plan, Option<&Path>),
    config: &placement::Prepared,
) -> Result<u8> {
    let tasks = graph.submissions();
    let domains = config.domains.as_ref().ok_or(Error::Contract)?;
    // An owned object graph uses the same retained object plan, input pins,
    // claims, artifact verification and acceptance as shared placed objects.
    let objects = graph.objects.as_ref();
    let inputs = objects.map(|_| graph.input_bindings());
    let (store, revision, cas) = match mode {
        Mode::Run => {
            PostgresTasks::validate_owned_local_objects(
                &tasks,
                &config.bindings,
                &config.snapshot,
                domains,
                objects,
            )
            .map_err(|_| Error::PlacementConfig)?;
            if objects.is_some() {
                endpoint.require_fresh()?;
            }
            let cas = artifact_store(plan, artifact_root, true)?;
            let mut store = endpoint.initialize()?;
            let (revision, _) = match objects {
                None => store.configure_owned_local_preview(
                    &tasks,
                    &config.bindings,
                    &config.snapshot,
                    domains,
                ),
                Some(objects) => store.configure_owned_local_objects(
                    &tasks,
                    &config.bindings,
                    &config.snapshot,
                    domains,
                    objects,
                    inputs.as_ref(),
                ),
            }
            .map_err(|_| Error::PlacementConflict)?;
            (store, revision, cas)
        }
        Mode::Resume => (
            endpoint.open_read_only()?,
            config.expected.ok_or(Error::PlacementConfig)?,
            artifact_store(plan, artifact_root, false)?,
        ),
        Mode::LinkedResume => return Err(Error::Contract),
    };
    let (owned, cut) = store
        .reopen_owned_local_objects(
            &tasks,
            &config.bindings,
            &config.snapshot,
            domains,
            revision,
            objects,
        )
        .map_err(|_| Error::PlacementConflict)?;
    if objects.is_some() && matches!(mode, Mode::Resume) {
        // Required predecessor bytes must still verify before any claim.
        preflight_objects(
            graph,
            &cut,
            cas.as_ref().map(OwnedObjectStore::view),
            ObjectPreflight::PlacedReplacement,
        )?;
    }
    let owned = Arc::new(owned);
    let mut active = BTreeMap::<&str, BTreeSet<String>>::new();
    for domain in owned
        .domains
        .values()
        .filter(|domain| !domain.state.draining)
    {
        let owner = domain.state.owner.as_deref().ok_or(Error::Native)?;
        active
            .entry(owner)
            .or_default()
            .extend(domain.members.iter().cloned());
    }
    let workers = Workers::Configured(
        revision,
        active
            .into_iter()
            .map(|(id, eligible)| CohortMember {
                id: id.into(),
                eligible,
                // Owned domains refuse per-slot interpreters.
                python: None,
            })
            .collect(),
        BTreeSet::new(),
        None,
    );
    let route = if objects.is_some() {
        Route::Json { placed: true }
    } else {
        Route::PlacedScalar
    };
    let mut cohort = postgres_cohort(endpoint, store, &workers, route)?;
    if cohort.workers.is_empty() {
        // A stopped/dormant cohort has no command workers to sweep expired
        // attempts. Resolve those via the ordinary recovery authority.
        for expired in cohort.launcher.preview_expired(deadline())? {
            cohort
                .launcher
                .recover_preview_expired(&expired, deadline())?;
        }
    }
    for worker in &mut cohort.workers {
        worker.owned = Some(Arc::clone(&owned));
    }
    run_postgres_workers(
        cohort,
        python,
        workers,
        graph,
        None,
        cas.as_ref().map(OwnedObjectStore::view),
    )
}

impl Cohort {
    pub(super) fn open(
        endpoint: &SocketEndpoint,
        mode: Mode,
        graph: &Graph<'_>,
        workers: usize,
    ) -> Result<Self> {
        let (socket, config) = endpoint.owned_unix()?;
        let tasks = graph.submissions();
        let deadlines = graph.deadlines();
        let terminal_rules = graph.terminal_rules();
        let checkpoint_root = graph.deferral_root();
        let once = graph.once_scopes()?.unwrap_or_default();
        let inputs = (checkpoint_root.is_none()
            && deadlines.is_empty()
            && tasks
                .iter()
                .all(|task| task.invocation.loss_policy == LossPolicy::Hold))
        .then(|| graph.input_bindings());
        // Four distinct owners for each worker and one launcher for plan
        // admission or verification and the final bounded status read.
        let pool = capacity(workers)?;
        let mut launcher =
            ReservedControl::reserve(&pool, Instant::now() + PLAN_BUDGET, |until| {
                Control::open_scalar_preview(
                    &socket,
                    config.clone().application_name("rustflow-scalar-launcher"),
                    &tasks,
                    inputs.as_ref(),
                    PreviewSchedule {
                        deadlines: &deadlines,
                        checkpoint_root,
                        terminal_rules: &terminal_rules,
                        once: &once,
                    },
                    matches!(mode, Mode::Run),
                    until,
                )
                .map_err(|error| match (mode, error) {
                    (Mode::Resume, PgError::Rejected(Rejection::Conflict | Rejection::Stale)) => {
                        Error::ResumeMismatch
                    }
                    (_, error) => error.into(),
                })
            })?;
        let idle_resume = matches!(mode, Mode::Resume)
            && match checkpoint_root {
                Some(root) => !launcher.preview_deferral_work(root, deadline())?.has_work,
                None => {
                    (!deadlines.is_empty() || !terminal_rules.is_empty())
                        && !launcher.preview_has_work(deadline())?
                }
            };
        let completed = if matches!(mode, Mode::Resume) && checkpoint_root.is_none() && !idle_resume
        {
            let snapshot = launcher.preview_snapshot(deadline())?;
            all_succeeded(&snapshot).then_some(snapshot)
        } else {
            None
        };
        if idle_resume || completed.is_some() {
            return Ok(Self {
                launcher,
                workers: Vec::new(),
                route: Route::Scalar,
                completed,
            });
        }
        Self::attach_workers(&pool, &socket, &config, launcher, workers, Route::Scalar)
    }

    /// Launcher plus `workers` worker owner sets for approved runs. The
    /// launcher only reads approvals and the final bounded report.
    pub(super) fn open_approved(endpoint: &SocketEndpoint, workers: usize) -> Result<Self> {
        let (socket, config) = endpoint.owned_unix()?;
        let pool = capacity(workers)?;
        let launcher = ReservedControl::reserve(&pool, Instant::now() + PLAN_BUDGET, |until| {
            Control::open_approved(
                &socket,
                config
                    .clone()
                    .application_name("rustflow-approved-launcher"),
                until,
            )
            .map_err(Error::from)
        })?;
        Self::attach_workers(&pool, &socket, &config, launcher, workers, Route::Approved)
    }

    pub(super) fn approved_snapshot(
        &mut self,
        runs: &[(&str, &str)],
    ) -> Result<(
        Vec<flow_store_postgres::ApprovalRecord>,
        Vec<flow_store_postgres::ApprovedTask>,
    )> {
        Ok(self.launcher.approved_snapshot(runs, deadline())?)
    }

    pub(super) fn attach_bound(
        endpoint: &SocketEndpoint,
        deployment: Deployment,
        workers: usize,
        route: Route,
    ) -> Result<Self> {
        let (socket, config) = endpoint.owned_unix()?;
        let pool = capacity(workers)?;
        let name = if matches!(route, Route::Json { .. }) {
            "rustflow-json-report"
        } else {
            "rustflow-scalar-report"
        };
        let launcher = ReservedControl::attach_with(&pool, None, |until| {
            Control::attach(
                &socket,
                config.clone().application_name(name),
                deployment,
                until,
            )
        })?;
        Self::attach_workers(&pool, &socket, &config, launcher, workers, route)
    }

    fn attach_workers(
        pool: &LocalAdmission,
        socket: &Path,
        config: &Config,
        launcher: Control,
        count: usize,
        route: Route,
    ) -> Result<Self> {
        let workers = (0..count)
            .map(|_| Worker::attach(pool, socket, config, launcher.deployment(), route))
            .collect::<Result<_>>()?;
        Ok(Self {
            launcher,
            workers,
            route,
            completed: None,
        })
    }

    /// Whether the cohort still runs workers; a completed or idle resume
    /// only reports.
    pub(super) fn has_workers(&self) -> bool {
        !self.workers.is_empty()
    }

    pub(super) fn deployment(&self) -> &Deployment {
        self.launcher.deployment()
    }

    /// The unconfigured scalar route (not placement, objects or approvals).
    pub(super) fn unconfigured_scalar(&self) -> bool {
        self.route == Route::Scalar
    }

    pub(super) fn report(&mut self, link: Option<&PreviewRerun>) -> Result<u8> {
        if let Some(snapshot) = self.completed.take() {
            return Ok(u8::from(!report(snapshot, link, None)?));
        }
        let (revision, tasks) = match self.route {
            Route::Approved => return Err(Error::Contract),
            Route::Scalar | Route::Bytes | Route::Json { placed: false } => {
                return Ok(u8::from(!report(
                    self.launcher.preview_snapshot(deadline())?,
                    link,
                    None,
                )?));
            }
            Route::PlacedScalar => self.launcher.placed_scalar_snapshot(deadline())?,
            Route::PlacedCheckpoint => self.launcher.placed_checkpoint_snapshot(deadline())?,
            Route::Json { placed: true } => self.launcher.placed_json_snapshot(deadline())?,
        };
        Ok(u8::from(!report(tasks, link, Some(revision))?))
    }
}

pub(super) fn capacity(workers: usize) -> Result<LocalAdmission> {
    let owners = 1 + 4 * workers as u64;
    LocalAdmission::new(Limits {
        // An all-offline cohort still needs its one status connection.
        tasks: workers.max(1) as u64,
        stage_bytes: 0,
        fds: owners * CONTROL_FDS + 1,
        providers: 0,
        control_slots: owners,
        control_fds: owners * CONTROL_FDS,
        attempt_fds: 1,
        provider_fds: 0,
    })
    .map_err(|_| Error::LeaseLost)
}

pub(super) struct NamedAcceptance {
    renewal: ReservedControl,
    acceptance: Acceptance,
    readback: RefCell<Acceptance>,
    pub(super) retired: bool,
}

impl NamedAcceptance {
    pub(super) fn attach(endpoint: &SocketEndpoint, deployment: &Deployment) -> Result<Self> {
        let pool = capacity(1)?;
        let (socket, config) = endpoint.owned_unix()?;
        let attach = |name| {
            ReservedControl::attach_with(&pool, None, |until| {
                Acceptance::attach(
                    &socket,
                    config.clone().application_name(name),
                    deployment.clone(),
                    until,
                )
            })
        };
        Ok(Self {
            renewal: ReservedControl::attach_unix(
                &pool,
                &socket,
                config.clone().application_name("rustflow-named-renewal"),
                deployment.clone(),
                None,
            )?,
            acceptance: attach("rustflow-named-acceptance")?,
            readback: RefCell::new(attach("rustflow-named-readback")?),
            retired: false,
        })
    }

    pub(super) fn prepare<T>(
        &mut self,
        claim: &Admission,
        started: Instant,
        prepare: impl FnOnce(Preparation<'_>) -> Result<(T, bool)>,
    ) -> Result<(T, Publication)> {
        let ((result, artifact), window) =
            self.renewal
                .supervise_attempt(claim, started, LEASE_MS, None, |watch| {
                    prepare(Preparation::Renewing(watch))
                })?;
        let window = self.renewal.for_completion(claim, window, None, artifact)?;
        Ok((result, Publication::Fenced(window)))
    }

    pub(super) fn complete(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        named: Option<(&NamedReturnBundle, &LocalArtifacts)>,
        timing: Publication,
    ) -> Result<Receipt> {
        let Publication::Fenced(window) = timing else {
            return Err(Error::LeaseLost);
        };
        window.check()?;
        match self.acceptance.complete_preview_named(
            completion,
            bundle,
            named,
            window.verification_deadline(),
            || window.io_deadline().min(deadline()),
        ) {
            Ok(receipt) => Ok(receipt),
            Err(PgError::Artifact(_)) => Err(Error::Artifact),
            Err(error) => {
                self.retired = true;
                Err(match error {
                    PgError::Rejected(Rejection::Stale) => Error::CompletionStale,
                    _ => Error::CompletionUnknown,
                })
            }
        }
    }

    pub(super) fn retains_exact(
        &self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        named: Option<&NamedReturnBundle>,
    ) -> bool {
        matches!(
            self.readback.borrow_mut().lookup_preview_named(completion, bundle, named, deadline()),
            Ok(Some(receipt)) if receipt.completion == *completion
        )
    }
}

pub(super) struct Worker {
    commands: RefCell<Control>,
    renewal: RefCell<ReservedControl>,
    acceptance: Acceptance,
    readback: RefCell<Acceptance>,
    retired: bool,
    route: Route,
    owned: Option<Arc<OwnedPlacement>>,
    // The plan's budgets; configured values apply to unconfigured routes only.
    budgets: PreviewBudgets,
}

impl Worker {
    pub(super) fn set_budgets(&mut self, budgets: PreviewBudgets) {
        self.budgets = budgets;
    }

    fn unconfigured(&self) -> bool {
        self.owned.is_none()
            && matches!(
                self.route,
                Route::Scalar | Route::Bytes | Route::Json { placed: false }
            )
    }

    fn attach(
        pool: &LocalAdmission,
        socket: &Path,
        config: &Config,
        deployment: &Deployment,
        route: Route,
    ) -> Result<Self> {
        let config_for = |name| {
            let route = if matches!(route, Route::Json { .. }) {
                "json"
            } else {
                "scalar"
            };
            let mut config = config.clone();
            config.application_name(format!("rustflow-{route}-{name}"));
            config
        };
        let attach = |name| {
            ReservedControl::attach_with(pool, None, |until| {
                Acceptance::attach(socket, &config_for(name), deployment.clone(), until)
                    .map(Acceptance::retain_after_stale_refusal)
            })
        };
        Ok(Self {
            commands: RefCell::new(ReservedControl::attach_with(pool, None, |until| {
                Control::attach(socket, &config_for("commands"), deployment.clone(), until)
            })?),
            renewal: RefCell::new(
                ReservedControl::attach_unix(
                    pool,
                    socket,
                    &config_for("renewal"),
                    deployment.clone(),
                    None,
                )?
                .retain_after_body_failure(),
            ),
            acceptance: attach("acceptance")?,
            readback: RefCell::new(attach("readback")?),
            retired: false,
            route,
            owned: None,
            budgets: PreviewBudgets::DEFAULT,
        })
    }

    /// Whether this worker can no longer claim: its acceptance owner retired
    /// on an unconfirmed exchange, or its renewal owner cannot supervise.
    pub(super) fn retired(&self) -> bool {
        self.retired || !self.renewal.borrow().is_live()
    }

    pub(super) fn register_worker(&mut self, worker: &str) -> Result<String> {
        Ok(self
            .commands
            .get_mut()
            .register_preview_worker(worker, deadline())?)
    }

    pub(super) fn register_worker_slot(
        &mut self,
        worker: &str,
        index: usize,
        count: usize,
    ) -> Result<String> {
        Ok(self.commands.get_mut().register_preview_worker_slot(
            worker,
            (index, count),
            deadline(),
        )?)
    }

    /// Recorded by the acceptance owner's command that ends the attempt.
    pub(super) fn stage_attempt_report(
        &mut self,
        attempt: &str,
        report: flow_model::native_lifecycle::AttemptReport,
    ) -> Result<()> {
        Ok(self.acceptance.stage_attempt_report(attempt, report)?)
    }

    pub(super) fn clear_attempt_report(&mut self) {
        self.acceptance.clear_attempt_report();
    }

    pub(super) fn ready(&mut self, after: Option<&InvocationId>) -> Result<ReadyPage> {
        Ok(self.commands.get_mut().preview_ready(after, deadline())?)
    }

    pub(super) fn deferral_work(&mut self, root: &InvocationId) -> Result<DeferralWork> {
        // A placed managed-object graph may have a checkpoint consumer.
        if self.route == (Route::Json { placed: false }) {
            return Err(Error::Contract);
        }
        Ok(self
            .commands
            .get_mut()
            .preview_deferral_work(root, deadline())?)
    }

    pub(super) fn claim_continuation(
        &mut self,
        id: &InvocationId,
        worker: &str,
        started: Instant,
        revision: Option<i64>,
    ) -> Result<Option<(Admission, Vec<u8>)>> {
        if self.route == (Route::Json { placed: false }) {
            return Err(Error::Contract);
        }
        self.commands
            .get_mut()
            .claim_preview_continuation(id, worker, LEASE_MS, revision, started + EXCHANGE_BUDGET)
            .map_err(|_| Error::LeaseLost)
    }

    pub(super) fn expired(&mut self) -> Result<Vec<InvocationId>> {
        Ok(self.commands.get_mut().preview_expired(deadline())?)
    }

    pub(super) fn recover_expired(&mut self, id: &InvocationId) -> Result<()> {
        if self.route == Route::Approved {
            self.commands
                .get_mut()
                .recover_approved_expired(id, deadline())?;
            return Ok(());
        }
        self.commands
            .get_mut()
            .recover_preview_expired(id, deadline())?;
        Ok(())
    }

    /// Claim under the current approval of the task's run. A missing or
    /// revoked approval is reported distinctly; it created no attempt.
    pub(super) fn claim_approved(
        &mut self,
        expected: PreviewSubmission<'_>,
        pins: &str,
        worker: &str,
        started: Instant,
    ) -> Result<Option<Admission>> {
        if self.route != Route::Approved {
            return Err(Error::Contract);
        }
        match self.commands.get_mut().claim_approved(
            expected,
            pins,
            worker,
            LEASE_MS,
            started + EXCHANGE_BUDGET,
        ) {
            Ok(claim) => Ok(claim),
            Err(PgError::NotApproved) => Err(Error::NotApproved),
            Err(PgError::Rejected(Rejection::Conflict)) => Err(Error::ApprovalConflict),
            Err(_) => Err(Error::LeaseLost),
        }
    }

    pub(super) fn approved_has_work(
        &mut self,
        supervised: &[(&str, &str)],
        admissible: &[(&str, &str)],
    ) -> Result<bool> {
        Ok(self
            .commands
            .get_mut()
            .approved_has_work(supervised, admissible, deadline())?)
    }

    pub(super) fn has_work(&mut self, offline_only: &BTreeSet<String>) -> Result<bool> {
        if let Some(cohort) = &self.owned {
            return Ok(self
                .commands
                .get_mut()
                .owned_preview_has_work(cohort, deadline())?);
        }
        Ok(self
            .commands
            .get_mut()
            .preview_has_work_except(offline_only, deadline())?)
    }

    pub(super) fn claim(
        &mut self,
        id: &InvocationId,
        expected: PreviewSubmission<'_>,
        once: bool,
        worker: &str,
        started: Instant,
        revision: Option<i64>,
    ) -> Result<Option<Admission>> {
        let until = started
            + if self.unconfigured() {
                Duration::from_millis(u64::from(self.budgets.exchange_ms))
            } else {
                EXCHANGE_BUDGET
            };
        let lease_ms = if self.unconfigured() {
            self.budgets.lease_ms()
        } else {
            LEASE_MS
        };
        let control = self.commands.get_mut();
        if let Some(cohort) = &self.owned {
            let Some((name, domain)) = cohort
                .domains
                .iter()
                .find(|(_, domain)| domain.members.contains(&id.task))
            else {
                return Err(Error::Native);
            };
            if revision != Some(cohort.revision)
                || domain.state.draining
                || domain.state.owner.as_deref() != Some(worker)
            {
                return Ok(None);
            }
            return control
                .claim_owned_ordinary(
                    id,
                    worker,
                    LEASE_MS,
                    DomainGrant {
                        domain: name,
                        placement_revision: cohort.revision,
                        generation: domain.state.generation,
                    },
                    until,
                )
                .map_err(|_| Error::LeaseLost);
        }
        match (self.route, revision) {
            (Route::PlacedScalar, Some(revision)) => {
                control.claim_placed_scalar(id, expected, worker, LEASE_MS, revision, until)
            }
            (Route::Json { placed: true }, Some(revision)) => {
                control.claim_placed_json(id, worker, LEASE_MS, revision, until)
            }
            (Route::PlacedCheckpoint, Some(revision)) => {
                control.claim_placed_checkpoint(id, worker, LEASE_MS, revision, until)
            }
            // A declared once-only task retains its guards with this claim.
            (Route::Scalar, None) if once => {
                control.claim_preview_once(id, worker, LEASE_MS, until)
            }
            (Route::Scalar | Route::Bytes | Route::Json { placed: false }, None) if !once => {
                control.claim_ordinary(id, worker, lease_ms, until)
            }
            _ => return Err(Error::Contract),
        }
        .map_err(|_| Error::LeaseLost)
    }

    pub(super) fn placement_revision(&mut self) -> Result<i64> {
        if matches!(
            self.route,
            Route::Scalar | Route::Bytes | Route::Json { placed: false }
        ) {
            return Err(Error::Contract);
        }
        Ok(self
            .commands
            .get_mut()
            .placed_preview_revision(deadline())?)
    }

    pub(super) fn supervise<T>(
        &self,
        claim: &Admission,
        started: Instant,
        cutoff: Option<i64>,
        stop: &AtomicBool,
        prepare: impl FnOnce(Preparation<'_>) -> Result<(T, bool)>,
    ) -> Result<(T, Publication)> {
        if cutoff.is_some_and(|cutoff| claim.lease_until_ms > cutoff) {
            return Err(Error::Native);
        }
        let mut renewal = self.renewal.borrow_mut();
        let budgets = if self.unconfigured() {
            self.budgets
        } else {
            PreviewBudgets::DEFAULT
        };
        let ((value, artifact), window) =
            renewal.supervise_budgeted(claim, started, budgets, Some(stop), |watch| {
                prepare(Preparation::Renewing(watch))
            })?;
        if artifact && !matches!(self.route, Route::Bytes | Route::Json { .. }) {
            return Err(Error::Contract);
        }
        let window = renewal.for_completion(claim, window, cutoff, artifact)?;
        Ok((value, Publication::Fenced(window)))
    }

    pub(super) fn predecessor(
        &self,
        commit: &str,
        with_bundle: bool,
        timing: Preparation<'_>,
    ) -> Result<(Receipt, Option<ResultBundle>)> {
        let Preparation::Renewing(watch) = timing else {
            return Err(Error::LeaseLost);
        };
        let cutoff = exchange_deadline(watch.window()?)?;
        let mut commands = self.commands.borrow_mut();
        if let Route::Json { placed } = self.route {
            commands.lookup_preview_json_predecessor(commit, with_bundle, placed, cutoff)?
        } else if self.route == Route::Approved {
            commands.lookup_approved_predecessor(commit, with_bundle, cutoff)?
        } else if self.route == Route::Bytes {
            commands.lookup_preview_bytes_predecessor(commit, with_bundle, cutoff)?
        } else {
            commands.lookup_preview_predecessor(commit, with_bundle, cutoff)?
        }
        .ok_or(Error::Native)
    }

    pub(super) fn record_retry(&mut self, fence: &Fence, timing: Publication) -> Result<bool> {
        let until = publication_deadline(timing)?;
        let result = self.acceptance.record_preview_retry(fence, until);
        self.accepted_response(result)
    }

    pub(super) fn defer(
        &mut self,
        fence: &Fence,
        delay_ms: u32,
        bytes: &[u8],
        timing: Publication,
    ) -> Result<()> {
        if self.route == (Route::Json { placed: false }) {
            return Err(Error::Contract);
        }
        let until = publication_deadline(timing)?;
        let result = self
            .acceptance
            .defer_ordinary_preview(fence, delay_ms, bytes, until);
        let result = self.accepted_response(result).map(|_| ());
        if matches!(
            self.route,
            Route::PlacedCheckpoint | Route::Json { placed: true }
        ) && matches!(result, Err(Error::CompletionUnknown))
            && matches!(
                self.readback
                    .get_mut()
                    .lookup_preview_deferral(fence, delay_ms, bytes, deadline()),
                Ok(Some(_))
            )
        {
            return Ok(());
        }
        result
    }

    pub(super) fn complete(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        artifact: Option<(ObjectStore<'_>, Option<u64>)>,
        timing: Publication,
    ) -> Result<Receipt> {
        let until = publication_deadline(timing)?;
        let Publication::Fenced(window) = timing else {
            return Err(Error::LeaseLost);
        };
        let result = match (self.route, artifact) {
            (Route::Json { placed }, Some((store, Some(limit)))) => {
                // Verify the exact accepted bytes outside SQL: the durable
                // local blob, or the pinned S3 version through EOF.
                let verify = |reference: &flow_model::artifact_ref::ArtifactRef,
                              limit: u64,
                              until: Instant| {
                    store
                        .verify_durable(reference, limit, until)
                        .inspect_err(|error| {
                            if matches!(store, ObjectStore::S3(_)) {
                                super::object_io::report_store_refusal("acceptance read", error.0);
                            }
                        })
                };
                self.acceptance.complete_preview_managed_object(
                    completion,
                    bundle.ok_or(Error::Contract)?,
                    (&verify, limit),
                    placed,
                    window.verification_deadline(),
                    || window.io_deadline().min(deadline()),
                )
            }
            (Route::Bytes, Some((store, None))) => self.acceptance.complete_preview_bytes(
                completion,
                bundle.ok_or(Error::Contract)?,
                store.local().ok_or(Error::Contract)?,
                window.verification_deadline(),
                || window.io_deadline().min(deadline()),
            ),
            (Route::Json { placed }, None) => self
                .acceptance
                .complete_preview_json_inline(completion, bundle, placed, until),
            (Route::Approved, None) => {
                self.acceptance
                    .complete_approved_inline(completion, bundle, || {
                        window.io_deadline().min(deadline())
                    })
            }
            (_, None) => self
                .acceptance
                .complete_installed_inline(completion, bundle, || {
                    window.io_deadline().min(deadline())
                }),
            _ => return Err(Error::Contract),
        };
        // A definite CAS refusal was made before sending an acceptance. Keep
        // the owner available for the common runner's fenced output failure.
        if matches!(result, Err(PgError::Artifact(_))) {
            return Err(Error::Artifact);
        }
        self.accepted_response(result)
    }

    /// Accept an ordinary asset task's verified local outputs and verdicts.
    pub(super) fn complete_assets(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &flow_store::native_artifacts::LocalArtifacts,
        timing: Publication,
    ) -> Result<Receipt> {
        let Publication::Fenced(window) = timing else {
            return Err(Error::LeaseLost);
        };
        window.check()?;
        let result = self.acceptance.complete_preview_asset_outputs(
            completion,
            bundle,
            cas,
            window.verification_deadline(),
            || window.io_deadline().min(deadline()),
        );
        if matches!(result, Err(PgError::Artifact(_))) {
            return Err(Error::Artifact);
        }
        self.accepted_response(result)
    }

    pub(super) fn retains_assets(&self, completion: &Completion, bundle: &ResultBundle) -> bool {
        matches!(
            self.readback.borrow_mut().lookup_preview_asset_outputs(completion, bundle, deadline()),
            Ok(Some(receipt)) if receipt.completion == *completion
        )
    }

    fn accepted_response<T>(&mut self, result: std::result::Result<T, PgError>) -> Result<T> {
        result.map_err(|error| match error {
            // A definitive stale-fence refusal rolled back with an
            // acknowledgement; the acceptance owner stays usable for this
            // worker's later, separately fenced completions.
            PgError::Rejected(Rejection::Stale) => Error::CompletionStale,
            _ => {
                // A successful exact readback can confirm the result, but cannot
                // make this worker's required acceptance owner usable again.
                self.retired = true;
                Error::CompletionUnknown
            }
        })
    }

    pub(super) fn retains_exact(
        &self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
    ) -> bool {
        let mut readback = self.readback.borrow_mut();
        let receipt = if let Route::Json { placed } = self.route {
            readback.lookup_preview_json(completion, bundle, placed, deadline())
        } else if self.route == Route::Approved {
            readback.lookup_approved_inline(completion, bundle, deadline())
        } else if self.route == Route::Bytes {
            readback.lookup_preview_bytes(completion, bundle, deadline())
        } else {
            readback.lookup_preview_inline(completion, bundle, deadline())
        };
        matches!(receipt, Ok(Some(receipt)) if receipt.completion == *completion)
    }
}

fn deadline() -> Instant {
    Instant::now() + EXCHANGE_BUDGET
}

fn exchange_deadline(window: Window) -> Result<Instant> {
    window.check()?;
    let budget = Duration::from_millis(u64::from(window.budgets().exchange_ms));
    Ok(window.io_deadline().min(Instant::now() + budget))
}

fn publication_deadline(timing: Publication) -> Result<Instant> {
    match timing {
        Publication::Fenced(window) => exchange_deadline(window),
        Publication::Legacy(_) => Err(Error::LeaseLost),
    }
}
