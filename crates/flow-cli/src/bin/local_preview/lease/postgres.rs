//! Bounded PostgreSQL renewal owner shared by installed and provisioned workers.

use super::{Error, Result, SUPERVISION_LIMIT, Watch, Window, exchange_budget, supervise_parts};
use crate::runner::{admission::LocalAdmission, child::LEASE_MS};
use flow_model::{
    native_task::{Admission, Deployment, Rejection},
    preview_submission::PreviewBudgets,
};
use flow_store_postgres::{Error as PgError, owned_control::Control};
use std::{
    path::Path,
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};
use tokio_postgres::Config;

/// One owned PostgreSQL exchange, derived from the preview lease (see
/// [`exchange_budget`]). It is not authority: renewals and completions are
/// also capped by the acknowledged window, and the store fences completion.
pub(in crate::runner) const EXCHANGE_BUDGET: Duration = exchange_budget(LEASE_MS);
// The Unix socket and headroom for the current-thread reactor's descriptors.
pub(in crate::runner) const CONTROL_FDS: u64 = 8;

pub(in crate::runner) struct ReservedControl {
    control: Option<Control>,
    cutoff: Option<Instant>,
    // Keep the owner object after a failed attempt; its session survives only
    // acknowledged exchanges and opted-in stale refusals. Off by default:
    // the owner retires on any failure.
    retain_after_body: bool,
}

impl ReservedControl {
    /// Keep this renewal owner for later claims after an attempt whose body
    /// failed or was lost, or whose fence was definitively refused. The
    /// control session survives only acknowledged exchanges and stale
    /// refusals; any unacknowledged renewal still retires it (see `is_live`).
    pub(in crate::runner) fn retain_after_body_failure(mut self) -> Self {
        self.retain_after_body = true;
        self.control = self.control.map(Control::retain_after_stale_refusal);
        self
    }

    /// Whether the owner can still issue a renewal. A retired or
    /// unacknowledged owner cannot supervise a further claim.
    pub(in crate::runner) fn is_live(&self) -> bool {
        self.control
            .as_ref()
            .is_some_and(|control| control.round_trips().is_some())
    }

    pub(in crate::runner) fn attach_materialization(
        pool: &LocalAdmission,
        path: &Path,
        config: &Config,
        deployment: Deployment,
    ) -> Result<Self> {
        let control = Self::attach_with(pool, None, |until| {
            Control::attach_materialization(path, config, deployment, until)
        })?;
        Ok(Self {
            control: Some(control),
            cutoff: None,
            retain_after_body: false,
        })
    }

    /// A distinct owner, attached before issuing a native claim. `cutoff` is
    /// the caller's already selected local work limit, not a fresh lease.
    #[cfg(test)]
    pub(in crate::runner) fn attach(
        pool: &LocalAdmission,
        path: &Path,
        config: &Config,
        deployment: Deployment,
        cutoff: Instant,
    ) -> Result<Self> {
        Self::attach_unix(pool, path, config, deployment, Some(cutoff))
    }

    pub(in crate::runner) fn attach_unix(
        pool: &LocalAdmission,
        path: &Path,
        config: &Config,
        deployment: Deployment,
        cutoff: Option<Instant>,
    ) -> Result<Self> {
        let control = Self::attach_with(pool, cutoff, |until| {
            Control::attach(path, config, deployment, until)
        })?;
        Ok(Self {
            control: Some(control),
            cutoff,
            retain_after_body: false,
        })
    }

    // The worker entry and the TLS test fixture are the only callers.
    #[cfg(any(
        all(test, feature = "remote-pg-inventory-test"),
        feature = "operator-shared-worker"
    ))]
    pub(in crate::runner) fn attach_tls(
        pool: &LocalAdmission,
        endpoint: &flow_store_postgres::owned_control::ProvisionedTls<'_>,
        allowance: &mut flow_store_postgres::owned_control::StartupAllowance,
        deployment: Deployment,
        cutoff: Instant,
    ) -> Result<Self> {
        let control = Self::attach_with(pool, Some(cutoff), |until| {
            Control::attach_tls(endpoint, allowance, deployment, until)
        })?;
        Ok(Self {
            control: Some(control),
            cutoff: Some(cutoff),
            retain_after_body: false,
        })
    }

    pub(in crate::runner) fn attach_with<T>(
        pool: &LocalAdmission,
        cutoff: Option<Instant>,
        attach: impl FnOnce(Instant) -> std::result::Result<T, PgError>,
    ) -> Result<T> {
        let now = Instant::now();
        let limit = now + EXCHANGE_BUDGET;
        let until = cutoff.map_or(limit, |cutoff| cutoff.min(limit));
        Self::reserve(pool, until, |until| {
            attach(until).map_err(|_| Error::LeaseLost)
        })
    }

    pub(in crate::runner) fn reserve<T>(
        pool: &LocalAdmission,
        until: Instant,
        attach: impl FnOnce(Instant) -> Result<T>,
    ) -> Result<T> {
        if Instant::now() >= until {
            return Err(Error::LeaseLost);
        }
        let permit = pool
            .try_control(CONTROL_FDS)
            .map_err(|_| Error::LeaseLost)?;
        // Neither failed startup nor socket retirement confirms server
        // cleanup. Consume the slot once for the lifetime of this pool.
        permit.retain();
        attach(until)
    }

    #[cfg(test)]
    pub(in crate::runner) fn supervise<T>(
        self,
        claim: &Admission,
        started: Instant,
        prepare: impl FnOnce(&Watch) -> Result<T>,
    ) -> Result<(T, Window)> {
        self.supervise_claim(claim, started, LEASE_MS, prepare)
    }

    pub(in crate::runner) fn initial_window(
        &self,
        claim: &Admission,
        started: Instant,
        lease_ms: u32,
    ) -> Window {
        let limit = started + SUPERVISION_LIMIT;
        Window::for_claim(
            started,
            claim.lease_until_ms,
            self.cutoff.map_or(limit, |cutoff| cutoff.min(limit)),
            lease_ms,
        )
    }

    #[cfg(any(test, feature = "operator-shared-worker"))]
    pub(in crate::runner) fn supervise_claim<T>(
        mut self,
        claim: &Admission,
        started: Instant,
        first_lease_ms: u32,
        prepare: impl FnOnce(&Watch) -> Result<T>,
    ) -> Result<(T, Window)> {
        self.supervise_attempt(claim, started, first_lease_ms, None, prepare)
    }

    pub(in crate::runner) fn supervise_attempt<T>(
        &mut self,
        claim: &Admission,
        started: Instant,
        first_lease_ms: u32,
        stop: Option<&AtomicBool>,
        prepare: impl FnOnce(&Watch) -> Result<T>,
    ) -> Result<(T, Window)> {
        let initial = self.initial_window(claim, started, first_lease_ms);
        self.supervise_window(claim, started, initial, stop, prepare)
    }

    /// Supervise one attempt under a plan's configured budgets: its lease,
    /// renewal schedule, exchange bound and supervision limit.
    pub(in crate::runner) fn supervise_budgeted<T>(
        &mut self,
        claim: &Admission,
        started: Instant,
        budgets: PreviewBudgets,
        stop: Option<&AtomicBool>,
        prepare: impl FnOnce(&Watch) -> Result<T>,
    ) -> Result<(T, Window)> {
        let limit = started + Duration::from_millis(budgets.supervision_ms());
        let initial = Window::for_claim(
            started,
            claim.lease_until_ms,
            self.cutoff.map_or(limit, |cutoff| cutoff.min(limit)),
            budgets.lease_ms(),
        )
        .budgeted(budgets);
        self.supervise_window(claim, started, initial, stop, prepare)
    }

    fn supervise_window<T>(
        &mut self,
        claim: &Admission,
        started: Instant,
        initial: Window,
        stop: Option<&AtomicBool>,
        prepare: impl FnOnce(&Watch) -> Result<T>,
    ) -> Result<(T, Window)> {
        let mut control = self.control.take().ok_or(Error::LeaseLost)?;
        // The shared loop joins after signalling stop. Only an in-flight
        // exchange can delay that join; it uses this absolute deadline and
        // retires locally without waiting for cleanup or a driver task.
        let parts = supervise_parts(
            initial,
            started,
            stop,
            |window| renew(&mut control, claim, window),
            prepare,
        );
        let result = parts.and_then(|(prepared, window)| {
            let window = window?;
            window.check()?;
            Ok((prepared?, window))
        });
        // A staging error surfaces only after the renewer joined with a live,
        // acknowledged window, so the owner stays usable for one retried
        // materialization attempt. An opted-in owner keeps its control after
        // any attempt failure; the session itself is gone unless every
        // renewal was acknowledged or definitively refused as stale, and it
        // never renews the ended attempt again. Otherwise the owner retires.
        if matches!(result, Ok(_) | Err(Error::MaterializationStaging)) || self.retain_after_body {
            self.control = Some(control);
        }
        result
    }

    pub(in crate::runner) fn for_completion(
        &mut self,
        claim: &Admission,
        window: Window,
        cutoff: Option<i64>,
        artifact: bool,
    ) -> Result<Window> {
        window.check()?;
        if window.needs_completion_renewal(cutoff, artifact) {
            let mut control = self.control.take().ok_or(Error::LeaseLost)?;
            let refreshed = renew(&mut control, claim, window)?;
            self.control = Some(control);
            Ok(refreshed)
        } else {
            Ok(window)
        }
    }
}

fn renew(control: &mut Control, claim: &Admission, window: Window) -> Result<Window> {
    let budgets = window.budgets();
    let budget = Duration::from_millis(u64::from(budgets.exchange_ms));
    window.renew_with(|sent| {
        let until = sent + budget.min(window.remaining_at(sent));
        control
            .renew(&claim.fence, budgets.lease_ms(), until)
            .map_err(|error| match error {
                PgError::Rejected(Rejection::Stale) => Error::LeaseRenewalStale,
                // The exchange itself, not the lease window, ran out.
                _ if sent.elapsed() >= budget => Error::ExchangeBudget,
                _ => Error::LeaseLost,
            })
    })
}

#[cfg(test)]
#[path = "postgres/tests.rs"]
mod tests;
