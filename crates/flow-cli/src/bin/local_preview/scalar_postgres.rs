//! Dedicated Unix-socket owners for ordinary scalar and placed JSON execution.

use super::{
    Error, Graph, Mode, Preparation, Publication, Result,
    admission::{Limits, LocalAdmission},
    child::LEASE_MS,
    lease::{
        Window,
        postgres::{CONTROL_FDS, EXCHANGE_BUDGET, ReservedControl},
    },
    report,
    store::SocketEndpoint,
};
use flow_model::{
    native_task::{
        Admission, Completion, Deployment, Fence, InvocationId, LossPolicy, Receipt, Rejection,
    },
    result_bundle::ResultBundle,
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::local_preview::DeferralWork};
use flow_store_postgres::{
    Error as PgError,
    owned_control::{Acceptance, Control, PreviewSchedule},
};
use std::{
    cell::RefCell,
    path::Path,
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};
use tokio_postgres::Config;

const PLAN_BUDGET: Duration = Duration::from_secs(5);

pub(super) struct Cohort {
    launcher: Control,
    pub(super) workers: Vec<Worker>,
    placed_json: bool,
}

impl Cohort {
    pub(super) fn open(
        endpoint: &SocketEndpoint,
        mode: Mode,
        graph: &Graph<'_>,
        workers: usize,
    ) -> Result<Self> {
        let (socket, config) = endpoint.owned_unix();
        let tasks = graph.submissions();
        let deadlines = graph.deadlines();
        let checkpoint_root = graph.deferral_root();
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
                None => !deadlines.is_empty() && !launcher.preview_has_work(deadline())?,
            };
        if idle_resume {
            return Ok(Self {
                launcher,
                workers: Vec::new(),
                placed_json: false,
            });
        }
        Self::attach_workers(&pool, &socket, &config, launcher, workers, false)
    }

    pub(super) fn attach_placed_json(
        endpoint: &SocketEndpoint,
        deployment: Deployment,
        workers: usize,
    ) -> Result<Self> {
        let (socket, config) = endpoint.owned_unix();
        let pool = capacity(workers)?;
        let launcher = ReservedControl::attach_with(&pool, None, |until| {
            Control::attach(
                &socket,
                config.clone().application_name("rustflow-json-report"),
                deployment,
                until,
            )
        })?;
        Self::attach_workers(&pool, &socket, &config, launcher, workers, true)
    }

    fn attach_workers(
        pool: &LocalAdmission,
        socket: &Path,
        config: &Config,
        launcher: Control,
        count: usize,
        placed_json: bool,
    ) -> Result<Self> {
        let workers = (0..count)
            .map(|_| Worker::attach(pool, socket, config, launcher.deployment(), placed_json))
            .collect::<Result<_>>()?;
        Ok(Self {
            launcher,
            workers,
            placed_json,
        })
    }

    pub(super) fn report(&mut self) -> Result<u8> {
        let (revision, tasks) = if self.placed_json {
            let (revision, tasks) = self.launcher.placed_json_snapshot(deadline())?;
            (Some(revision), tasks)
        } else {
            (None, self.launcher.preview_snapshot(deadline())?)
        };
        Ok(u8::from(!report(tasks, None, revision)?))
    }
}

fn capacity(workers: usize) -> Result<LocalAdmission> {
    let owners = 1 + 4 * workers as u64;
    LocalAdmission::new(Limits {
        tasks: workers as u64,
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

pub(super) struct Worker {
    commands: RefCell<Control>,
    renewal: RefCell<ReservedControl>,
    acceptance: Acceptance,
    readback: RefCell<Acceptance>,
    retired: bool,
    placed_json: bool,
}

impl Worker {
    fn attach(
        pool: &LocalAdmission,
        socket: &Path,
        config: &Config,
        deployment: &Deployment,
        placed_json: bool,
    ) -> Result<Self> {
        let config_for = |name| {
            let route = if placed_json { "json" } else { "scalar" };
            let mut config = config.clone();
            config.application_name(format!("rustflow-{route}-{name}"));
            config
        };
        let attach = |name| {
            ReservedControl::attach_with(pool, None, |until| {
                Acceptance::attach(socket, &config_for(name), deployment.clone(), until)
            })
        };
        Ok(Self {
            commands: RefCell::new(ReservedControl::attach_with(pool, None, |until| {
                Control::attach(socket, &config_for("commands"), deployment.clone(), until)
            })?),
            renewal: RefCell::new(ReservedControl::attach_unix(
                pool,
                socket,
                &config_for("renewal"),
                deployment.clone(),
                None,
            )?),
            acceptance: attach("acceptance")?,
            readback: RefCell::new(attach("readback")?),
            retired: false,
            placed_json,
        })
    }

    pub(super) fn retired(&self) -> bool {
        self.retired
    }

    pub(super) fn register_worker(&mut self, worker: &str) -> Result<String> {
        Ok(self
            .commands
            .get_mut()
            .register_preview_worker(worker, deadline())?)
    }

    pub(super) fn ready(&mut self) -> Result<Vec<InvocationId>> {
        Ok(self.commands.get_mut().preview_ready(deadline())?)
    }

    pub(super) fn deferral_work(&mut self, root: &InvocationId) -> Result<DeferralWork> {
        if self.placed_json {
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
    ) -> Result<Option<(Admission, Vec<u8>)>> {
        if self.placed_json {
            return Err(Error::Contract);
        }
        self.commands
            .get_mut()
            .claim_preview_continuation(id, worker, LEASE_MS, started + EXCHANGE_BUDGET)
            .map_err(|_| Error::LeaseLost)
    }

    pub(super) fn expired(&mut self) -> Result<Vec<InvocationId>> {
        Ok(self.commands.get_mut().preview_expired(deadline())?)
    }

    pub(super) fn recover_expired(&mut self, id: &InvocationId) -> Result<()> {
        self.commands
            .get_mut()
            .recover_preview_expired(id, deadline())?;
        Ok(())
    }

    pub(super) fn has_work(&mut self) -> Result<bool> {
        Ok(self.commands.get_mut().preview_has_work(deadline())?)
    }

    pub(super) fn claim(
        &mut self,
        id: &InvocationId,
        worker: &str,
        started: Instant,
        revision: Option<i64>,
    ) -> Result<Option<Admission>> {
        let until = started + EXCHANGE_BUDGET;
        let control = self.commands.get_mut();
        match (self.placed_json, revision) {
            (true, Some(revision)) => {
                control.claim_placed_json(id, worker, LEASE_MS, revision, until)
            }
            (false, None) => control.claim_ordinary(id, worker, LEASE_MS, until),
            _ => return Err(Error::Contract),
        }
        .map_err(|_| Error::LeaseLost)
    }

    pub(super) fn placement_revision(&mut self) -> Result<i64> {
        if !self.placed_json {
            return Err(Error::Contract);
        }
        Ok(self.commands.get_mut().placed_json_revision(deadline())?)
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
        let ((value, artifact), window) = self.renewal.borrow_mut().supervise_attempt(
            claim,
            started,
            LEASE_MS,
            Some(stop),
            |watch| prepare(Preparation::Renewing(watch)),
        )?;
        if artifact && !self.placed_json {
            return Err(Error::Contract);
        }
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
        if self.placed_json {
            commands.lookup_placed_json_predecessor(commit, with_bundle, cutoff)?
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
        if self.placed_json {
            return Err(Error::Contract);
        }
        let until = publication_deadline(timing)?;
        let result = self
            .acceptance
            .defer_ordinary_preview(fence, delay_ms, bytes, until);
        self.accepted_response(result).map(|_| ())
    }

    pub(super) fn complete(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        artifact: Option<(&LocalArtifacts, Option<u64>)>,
        timing: Publication,
    ) -> Result<Receipt> {
        let until = publication_deadline(timing)?;
        let result = match (self.placed_json, artifact) {
            (true, Some((cas, Some(limit)))) => {
                let Publication::Fenced(window) = timing else {
                    return Err(Error::Contract);
                };
                self.acceptance.complete_placed_json_object(
                    completion,
                    bundle.ok_or(Error::Contract)?,
                    cas,
                    limit,
                    window.verification_deadline(),
                    || window.io_deadline().min(deadline()),
                )
            }
            (true, None) => self
                .acceptance
                .complete_placed_json_inline(completion, bundle, until),
            (false, None) => self
                .acceptance
                .complete_preview_inline(completion, bundle, until),
            _ => return Err(Error::Contract),
        };
        // A definite CAS refusal was made before sending an acceptance. Keep
        // the owner available for the common runner's fenced output failure.
        if matches!(result, Err(PgError::Artifact(_))) {
            return Err(Error::Artifact);
        }
        self.accepted_response(result)
    }

    fn accepted_response<T>(&mut self, result: std::result::Result<T, PgError>) -> Result<T> {
        result.map_err(|error| {
            // A successful exact readback can confirm the result, but cannot
            // make this worker's required acceptance owner usable again.
            self.retired = true;
            match error {
                PgError::Rejected(Rejection::Stale) => Error::CompletionStale,
                _ => Error::CompletionUnknown,
            }
        })
    }

    pub(super) fn retains_exact(
        &self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
    ) -> bool {
        let mut readback = self.readback.borrow_mut();
        let receipt = if self.placed_json {
            readback.lookup_placed_json(completion, bundle, deadline())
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
    Ok(window.io_deadline().min(deadline()))
}

fn publication_deadline(timing: Publication) -> Result<Instant> {
    match timing {
        Publication::Fenced(window) => exchange_deadline(window),
        Publication::Legacy(_) => Err(Error::LeaseLost),
    }
}
