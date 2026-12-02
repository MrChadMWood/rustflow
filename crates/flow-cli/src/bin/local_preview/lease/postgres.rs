//! Opt-in local fixture composition; not selected by the worker CLI.

use super::{Error, Result, SUPERVISION_LIMIT, Watch, Window, supervise_with};
use crate::runner::{admission::LocalAdmission, child::LEASE_MS};
use flow_model::native_task::{Admission, Deployment, Rejection};
use flow_store_postgres::{Error as PgError, owned_control::Control};
use std::{
    path::Path,
    time::{Duration, Instant},
};
use tokio_postgres::Config;

const EXCHANGE_BUDGET: Duration = Duration::from_millis(900);
// The Unix socket and headroom for the current-thread reactor's descriptors.
pub(in crate::runner) const CONTROL_FDS: u64 = 8;

pub(in crate::runner) struct ReservedControl {
    control: Control,
    cutoff: Instant,
}

impl ReservedControl {
    /// A distinct owner, attached before issuing a native claim. `cutoff` is
    /// the caller's already selected local work limit, not a fresh lease.
    pub(in crate::runner) fn attach(
        pool: &LocalAdmission,
        path: &Path,
        config: &Config,
        deployment: Deployment,
        cutoff: Instant,
    ) -> Result<Self> {
        Self::attach_with(pool, cutoff, |until| {
            Control::attach(path, config, deployment, until)
        })
    }

    #[cfg(any(
        feature = "remote-pg-inventory-test",
        feature = "operator-shared-worker"
    ))]
    pub(in crate::runner) fn attach_tls(
        pool: &LocalAdmission,
        endpoint: &flow_store_postgres::owned_control::ProvisionedTls<'_>,
        allowance: &mut flow_store_postgres::owned_control::StartupAllowance,
        deployment: Deployment,
        cutoff: Instant,
    ) -> Result<Self> {
        Self::attach_with(pool, cutoff, |until| {
            Control::attach_tls(endpoint, allowance, deployment, until)
        })
    }

    fn attach_with(
        pool: &LocalAdmission,
        cutoff: Instant,
        attach: impl FnOnce(Instant) -> std::result::Result<Control, PgError>,
    ) -> Result<Self> {
        let now = Instant::now();
        let until = cutoff.min(now + EXCHANGE_BUDGET);
        if now >= until {
            return Err(Error::LeaseLost);
        }
        let permit = pool
            .try_control(CONTROL_FDS)
            .map_err(|_| Error::LeaseLost)?;
        // Neither a failed startup nor dropping an attached socket confirms
        // server cleanup. This one-shot fixture never returns the charge to
        // the pool. No reconnect, automatic repeat or rollback claim.
        permit.retain();
        let control = attach(until).map_err(|_| Error::LeaseLost)?;
        Ok(Self { control, cutoff })
    }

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
        Window::for_claim(
            started,
            claim.lease_until_ms,
            self.cutoff.min(started + SUPERVISION_LIMIT),
            lease_ms,
        )
    }

    pub(in crate::runner) fn supervise_claim<T>(
        mut self,
        claim: &Admission,
        started: Instant,
        first_lease_ms: u32,
        prepare: impl FnOnce(&Watch) -> Result<T>,
    ) -> Result<(T, Window)> {
        let initial = self.initial_window(claim, started, first_lease_ms);
        // The shared loop joins after signalling stop. Only an in-flight
        // exchange can delay that join; it uses this absolute deadline and
        // retires locally without waiting for cleanup or a driver task.
        supervise_with(
            initial,
            started,
            |window| {
                window.renew_with(|sent| {
                    let until = sent + EXCHANGE_BUDGET.min(window.remaining_at(sent));
                    self.control
                        .renew(&claim.fence, LEASE_MS, until)
                        .map_err(|error| match error {
                            PgError::Rejected(Rejection::Stale) => Error::LeaseRenewalStale,
                            _ => Error::LeaseLost,
                        })
                })
            },
            prepare,
        )
    }
}

#[cfg(test)]
#[path = "postgres/tests.rs"]
mod tests;
