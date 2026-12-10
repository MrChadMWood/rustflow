//! Dedicated Unix-socket owners for the ordinary scalar worker loop.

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
    native_task::{Admission, Completion, Deployment, Fence, InvocationId, Receipt, Rejection},
    result_bundle::ResultBundle,
};
use flow_store_postgres::{
    Error as PgError,
    owned_control::{Acceptance, Control},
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
}

impl Cohort {
    pub(super) fn open(
        endpoint: &SocketEndpoint,
        mode: Mode,
        graph: &Graph<'_>,
        workers: usize,
    ) -> Result<Self> {
        let (socket, config) = endpoint.owned_unix();
        // Four distinct owners for each worker and one launcher for plan
        // admission or verification and the final bounded status read.
        let owners = 1 + 4 * workers as u64;
        let pool = LocalAdmission::new(Limits {
            tasks: workers as u64,
            stage_bytes: 0,
            fds: owners * CONTROL_FDS + 1,
            providers: 0,
            control_slots: owners,
            control_fds: owners * CONTROL_FDS,
            attempt_fds: 1,
            provider_fds: 0,
        })
        .map_err(|_| Error::LeaseLost)?;
        let launcher = ReservedControl::reserve(&pool, Instant::now() + PLAN_BUDGET, |until| {
            Control::open_scalar_preview(
                &socket,
                config.clone().application_name("rustflow-scalar-launcher"),
                &graph.submissions(),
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
        let workers = (0..workers)
            .map(|_| Worker::attach(&pool, &socket, &config, launcher.deployment()))
            .collect::<Result<_>>()?;
        Ok(Self { launcher, workers })
    }

    pub(super) fn report(&mut self) -> Result<u8> {
        let tasks = self.launcher.preview_snapshot(deadline())?;
        Ok(u8::from(!report(tasks, None, None)?))
    }
}

pub(super) struct Worker {
    commands: RefCell<Control>,
    renewal: RefCell<ReservedControl>,
    acceptance: Acceptance,
    readback: RefCell<Acceptance>,
    retired: bool,
}

impl Worker {
    fn attach(
        pool: &LocalAdmission,
        socket: &Path,
        config: &Config,
        deployment: &Deployment,
    ) -> Result<Self> {
        let attach = |name| {
            ReservedControl::attach_with(pool, None, |until| {
                Acceptance::attach(
                    socket,
                    config.clone().application_name(name),
                    deployment.clone(),
                    until,
                )
            })
        };
        Ok(Self {
            commands: RefCell::new(ReservedControl::attach_with(pool, None, |until| {
                Control::attach(
                    socket,
                    config.clone().application_name("rustflow-scalar-commands"),
                    deployment.clone(),
                    until,
                )
            })?),
            renewal: RefCell::new(ReservedControl::attach_unix(
                pool,
                socket,
                config.clone().application_name("rustflow-scalar-renewal"),
                deployment.clone(),
                None,
            )?),
            acceptance: attach("rustflow-scalar-acceptance")?,
            readback: RefCell::new(attach("rustflow-scalar-readback")?),
            retired: false,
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
    ) -> Result<Option<Admission>> {
        self.commands
            .get_mut()
            .claim_ordinary(id, worker, LEASE_MS, started + EXCHANGE_BUDGET)
            .map_err(|_| Error::LeaseLost)
    }

    pub(super) fn supervise<T>(
        &self,
        claim: &Admission,
        started: Instant,
        stop: &AtomicBool,
        prepare: impl FnOnce(Preparation<'_>) -> Result<(T, bool)>,
    ) -> Result<(T, Publication)> {
        let ((value, artifact), window) = self.renewal.borrow_mut().supervise_attempt(
            claim,
            started,
            LEASE_MS,
            Some(stop),
            |watch| prepare(Preparation::Renewing(watch)),
        )?;
        if artifact {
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
        self.commands
            .borrow_mut()
            .lookup_preview_predecessor(commit, with_bundle, cutoff)?
            .ok_or(Error::Native)
    }

    pub(super) fn record_retry(&mut self, fence: &Fence, timing: Publication) -> Result<bool> {
        let until = publication_deadline(timing)?;
        let result = self.acceptance.record_preview_retry(fence, until);
        self.accepted_response(result)
    }

    pub(super) fn complete(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        timing: Publication,
    ) -> Result<Receipt> {
        let until = publication_deadline(timing)?;
        let result = self
            .acceptance
            .complete_preview_inline(completion, bundle, until);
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
        matches!(
            self.readback.borrow_mut().lookup_preview_inline(completion, bundle, deadline()),
            Ok(Some(receipt)) if receipt.completion == *completion
        )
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
