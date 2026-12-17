//! Transport-owning native command sessions.

use super::*;
use postgres::{Statement, ToStatement};
use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::{Context, Poll},
    time::Instant,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    runtime::{Builder, Runtime},
    time::timeout_at,
};
use tokio_postgres::{AsyncMessage, Connection};

#[cfg(any(test, feature = "unix-control"))]
use {
    std::path::Path,
    tokio::net::UnixStream,
    tokio_postgres::{Config, NoTls, config::SslMode},
};

mod acceptance;
pub use acceptance::{Acceptance, CompletionDeadlines};
#[cfg(feature = "unix-control")]
mod approved;
#[cfg(any(feature = "retained-registration", feature = "unix-control-test"))]
mod db_host_registration;
#[cfg(feature = "unix-control")]
mod preview;
#[cfg(feature = "unix-control-test")]
#[doc(hidden)]
pub use db_host_registration::register_db_host_once;
#[cfg(any(feature = "retained-registration", feature = "unix-control-test"))]
pub use db_host_registration::{
    RegistrationPins, RegistrationSelection, RetainedRegistration, register_retained_db_host_once,
};
#[cfg(feature = "unix-control")]
pub use preview::PreviewSchedule;
#[cfg(feature = "remote-pg-startup")]
mod remote;
#[cfg(feature = "remote-pg-startup")]
pub use remote::{ProvisionedTls, claim_ordinary_once_tls};

type Driver =
    dyn FnMut(&mut Context<'_>) -> Poll<Option<Result<AsyncMessage, tokio_postgres::Error>>> + Send;

struct Session {
    client: tokio_postgres::Client,
    drive: Box<Driver>,
    runtime: Runtime,
}

/// One non-renewable physical start, provisioned by a trusted launcher after
/// its own accounting decision. Not a database slot, a retry token, or an
/// accounting store. Never issue one based on socket closure or SQL outcome.
#[must_use]
pub struct StartupAllowance {
    spent: bool,
}

impl StartupAllowance {
    /// Called only when importing an explicit, previously reserved start.
    pub fn provisioned_once() -> Self {
        Self { spent: false }
    }

    pub fn is_spent(&self) -> bool {
        self.spent
    }

    /// Consume immediately before one dial. Expiry before a dial does not
    /// return any externally charged capacity. After this succeeds, no path
    /// re-arms the allowance, including pre-authentication refusal.
    pub fn begin(&mut self, until: Instant) -> Result<(), Error> {
        if self.spent {
            return Err(Error::StartupExhausted);
        }
        if Instant::now() >= until {
            return Err(Error::ControlUnacknowledged);
        }
        self.spent = true;
        Ok(())
    }
}

pub struct Control {
    deployment: Deployment,
    // A permanently empty slot after an unacknowledged exchange. Dropping the
    // transport never returns admission capacity or proves backend cleanup.
    session: Option<Session>,
}

fn within<T>(
    runtime: &Runtime,
    until: Instant,
    future: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    if Instant::now() >= until {
        return Err(Error::ControlUnacknowledged);
    }
    let mut future = pin!(future);
    let result = runtime.block_on(async {
        timeout_at(
            until.into(),
            poll_fn(|cx| {
                if Instant::now() >= until {
                    Poll::Ready(Err(Error::ControlUnacknowledged))
                } else {
                    future.as_mut().poll(cx)
                }
            }),
        )
        .await
    });
    // A poll on the deadline is not fresh authority, even if it returned data.
    if Instant::now() >= until {
        return Err(Error::ControlUnacknowledged);
    }
    result.map_err(|_| Error::ControlUnacknowledged)?
}

impl Control {
    /// The create-only materialization route uses the same native lease
    /// decision, but deliberately does not attach as an ordinary preview.
    #[cfg(feature = "unix-control")]
    pub fn attach_materialization(
        path: &Path,
        config: &Config,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        let mut session = Session::connect_peer(PeerStartup::legacy_fixture(path, config), until)?;
        session.transaction(
            until,
            "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            READ_SETTINGS,
            |tx| {
                inspect_deployment(tx, &deployment)?;
                check_format(tx)?;
                if !preview_materialization::has_marker(tx)? {
                    return Err(Error::UnsupportedFormat);
                }
                Ok(())
            },
        )?;
        Ok(Self {
            deployment,
            session: Some(session),
        })
    }

    #[cfg(any(test, feature = "unix-control"))]
    pub fn attach(
        path: &Path,
        config: &Config,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        let session = Session::attach_unix(path, config, &deployment, until)?;
        Ok(Self {
            deployment,
            session: Some(session),
        })
    }

    pub fn renew(&mut self, fence: &Fence, lease_ms: u32, until: Instant) -> Result<i64, Error> {
        renewal::validate_request(fence, lease_ms)?;
        self.command(until, |tx, deployment| {
            renewal::decide(tx, deployment, fence, lease_ms)
        })
    }

    /// The caller reserves distinct renewal and acceptance owners before
    /// claiming. An acknowledged decision leaves this owner open for reuse.
    pub fn claim_ordinary(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        until: Instant,
    ) -> Result<Option<Admission>, Error> {
        let Some(request) = ordinary_claim(id, worker, lease_ms)? else {
            return Ok(None);
        };
        self.claim_request(request, until)
    }

    fn claim_request(
        &mut self,
        request: protected::ClaimRequest<'_>,
        until: Instant,
    ) -> Result<Option<Admission>, Error> {
        self.command(until, |tx, deployment| request.decide(tx, deployment))
    }

    /// Read a claim-pinned predecessor on the bounded command owner, never
    /// the renewal owner. The caller compares the receipt to its admission.
    pub fn lookup_preview_predecessor(
        &mut self,
        commit: &str,
        with_bundle: bool,
        until: Instant,
    ) -> Result<Option<(Receipt, Option<flow_model::result_bundle::ResultBundle>)>, Error> {
        validate(valid_key(commit))?;
        self.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            checkpoint::lookup_preview_predecessor(tx, deployment, commit, with_bundle)
        })
    }

    fn snapshot<T>(
        &mut self,
        until: Instant,
        decide: impl FnOnce(&mut Exchange<'_>, &Deployment) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.exchange(
            until,
            "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            READ_SETTINGS,
            |tx, deployment| {
                inspect_deployment(tx, deployment)?;
                decide(tx, deployment)
            },
        )
    }

    fn command<T>(
        &mut self,
        until: Instant,
        decide: impl FnOnce(&mut Exchange<'_>, &Deployment) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.exchange(
            until,
            "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
            WRITE_SETTINGS,
            |tx, deployment| {
                lock_active_deployment(tx, deployment)?;
                decide(tx, deployment)
            },
        )
    }

    fn exchange<T>(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
        decide: impl FnOnce(&mut Exchange<'_>, &Deployment) -> Result<T, Error>,
    ) -> Result<T, Error> {
        // Take first: a timed-out, disconnected, or unwinding exchange cannot
        // leave a client or driver available for a later call.
        let mut session = self.session.take().ok_or(Error::ControlUnacknowledged)?;
        let result = session.transaction(until, start, settings, |tx| decide(tx, &self.deployment));
        // A definitive rejection is distinct from losing the command/rollback
        // response, but neither permits continuing with this authority.
        if result.is_ok() {
            self.session = Some(session);
        }
        result
    }
}

fn ordinary_claim<'a>(
    id: &'a InvocationId,
    worker: &'a str,
    lease_ms: u32,
) -> Result<Option<protected::ClaimRequest<'a>>, Error> {
    protected::ClaimRequest::new(id, worker, lease_ms, protected::ClaimRoute::Ordinary)
}

/// Fixture only. Uses a fresh connection for one ordinary claim, from attach
/// through final acknowledgment. The caller must reserve its task and SQL/FD
/// capacity before calling. A decision ACK does not acknowledge backend exit;
/// an unacknowledged exchange also leaves the task outcome unknown.
#[cfg(any(test, feature = "unix-control-test"))]
pub fn claim_ordinary_once(
    path: &Path,
    config: &Config,
    deployment: &Deployment,
    id: &InvocationId,
    worker: &str,
    lease_ms: u32,
    until: Instant,
) -> Result<Option<Admission>, Error> {
    claim_once(deployment, id, worker, lease_ms, until, || {
        Session::attach_unix(path, config, deployment, until)
    })
}

#[cfg(any(test, feature = "unix-control-test", feature = "remote-pg-startup"))]
fn claim_once(
    deployment: &Deployment,
    id: &InvocationId,
    worker: &str,
    lease_ms: u32,
    until: Instant,
    attach: impl FnOnce() -> Result<Session, Error>,
) -> Result<Option<Admission>, Error> {
    let Some(request) = ordinary_claim(id, worker, lease_ms)? else {
        return Ok(None);
    };
    let mut control = Control {
        deployment: deployment.clone(),
        session: Some(attach()?),
    };
    control.claim_request(request, until)
}

#[cfg(feature = "unix-control-test")]
pub enum FixtureEndpoint<'a> {
    Unix(PeerStartup<'a>),
    #[cfg(feature = "remote-pg-startup")]
    Tls(&'a ProvisionedTls<'a>, &'a mut StartupAllowance),
}

#[cfg(any(test, feature = "unix-control"))]
pub struct PeerStartup<'a> {
    path: &'a Path,
    config: &'a Config,
    allowance: Option<&'a mut StartupAllowance>,
}

#[cfg(any(test, feature = "unix-control"))]
impl<'a> PeerStartup<'a> {
    pub fn guarded(
        path: &'a Path,
        config: &'a Config,
        allowance: &'a mut StartupAllowance,
    ) -> Self {
        Self {
            path,
            config,
            allowance: Some(allowance),
        }
    }

    /// Unix startup after the caller has charged capacity locally. This
    /// path does not consume a separately provisioned startup allowance.
    pub fn legacy_fixture(path: &'a Path, config: &'a Config) -> Self {
        Self {
            path,
            config,
            allowance: None,
        }
    }
}

#[cfg(feature = "unix-control-test")]
impl<'a> From<PeerStartup<'a>> for FixtureEndpoint<'a> {
    fn from(peer: PeerStartup<'a>) -> Self {
        Self::Unix(peer)
    }
}

#[cfg(feature = "unix-control-test")]
pub enum FixtureMode {
    Publish,
    Discover,
}

/// Fixed statements for the side-table fixture, without native decision helpers.
#[cfg(feature = "unix-control-test")]
pub trait FixtureSql {
    fn batch_execute(&mut self, sql: &str) -> Result<(), Error>;
    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error>;
    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error>;
    fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error>;
}

#[cfg(feature = "unix-control-test")]
impl<T: TransactionSql> FixtureSql for T {
    fn batch_execute(&mut self, sql: &str) -> Result<(), Error> {
        TransactionSql::batch_execute(self, sql)
    }

    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error> {
        TransactionSql::query_opt(self, sql, params)
    }

    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error> {
        TransactionSql::query_one(self, sql, params)
    }

    fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error> {
        TransactionSql::execute(self, sql, params)
    }
}

/// One dedicated fixture connection for a bounded side-table decision. The
/// callback must use fixed SQL, propagate SQL errors, and do no blocking work
/// outside of the exchange. It does not receive native task command authority.
/// The connection is always retired (also on unwind), not pooled or detached.
#[cfg(feature = "unix-control-test")]
pub fn fixture_transaction<T, E: From<Error>>(
    endpoint: FixtureEndpoint<'_>,
    mode: FixtureMode,
    until: Instant,
    settings: &str,
    decide: impl FnOnce(&mut dyn FixtureSql) -> Result<T, E>,
) -> Result<T, E> {
    let start = match mode {
        FixtureMode::Publish => "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
        FixtureMode::Discover => "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    };
    // The SQL authorities here deliberately do not need the native attach
    // grants. Authenticate first, then execute their scoped side-table SQL.
    let mut session = match endpoint {
        FixtureEndpoint::Unix(peer) => Session::connect_peer(peer, until)?,
        #[cfg(feature = "remote-pg-startup")]
        FixtureEndpoint::Tls(endpoint, allowance) => {
            Session::connect_tls_side_table(endpoint, allowance, until)?
        }
    };
    let mut exchange = session.begin(until, start, settings)?;
    let value = decide(&mut exchange)?;
    exchange.commit()?;
    Ok(value)
}

/// Deployment-owner provisioning only, after an acknowledged ordinary claim.
/// Run the role allocation and side-table bind under the native locks and in
/// one commit, without renewing, claiming or accepting. Never pass admissions
/// reconstructed from untrusted requests.
#[cfg(feature = "unix-control-test")]
pub fn fixture_allocate_original_ordinary<E: From<Error>>(
    peer: PeerStartup<'_>,
    admission: &Admission,
    confirmed_until_ms: i64,
    until: Instant,
    allocate: impl FnOnce(&mut dyn FixtureSql, i64) -> Result<(), E>,
) -> Result<(), E> {
    let fence = &admission.fence;
    validate(valid_fence(fence) && admission.invocation.id == fence.invocation)?;
    let mut session = Session::attach_peer(peer, &fence.deployment, until)?;
    let mut tx = session.begin(
        until,
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
        WRITE_SETTINGS,
    )?;
    lock_active_deployment(&mut tx, &fence.deployment)?;
    let invocation = lock_invocation(&mut tx, &fence.invocation)?;
    let live = invocation
        .as_ref()
        .ok_or(Error::Rejected(Rejection::Stale))?;
    if !live.ordinary || live.invocation != admission.invocation {
        return Err(Error::Rejected(Rejection::Stale).into());
    }
    ordinary_object::check_cutoff_route(&mut tx, &fence.deployment, live)?;
    let (attempt, now) = active_fence(&mut tx, invocation.as_ref(), fence)?;
    // A later durable deadline might be from a renewal whose reply was lost.
    // Never derive confirmed authority from it. The trusted original caller
    // supplies its acknowledged window; the database is only an upper bound.
    if confirmed_until_ms < admission.lease_until_ms
        || confirmed_until_ms > attempt.deadline
        || now >= confirmed_until_ms
    {
        return Err(Error::Rejected(Rejection::Stale).into());
    }
    allocate(&mut tx, confirmed_until_ms)?;
    tx.commit()?;
    Ok(())
}

impl Session {
    #[cfg(any(test, feature = "unix-control"))]
    fn attach_unix(
        path: &Path,
        config: &Config,
        deployment: &Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        Self::attach_peer(PeerStartup::legacy_fixture(path, config), deployment, until)
    }

    #[cfg(any(test, feature = "unix-control"))]
    fn attach_peer(
        peer: PeerStartup<'_>,
        deployment: &Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        validate(valid_deployment(deployment))?;
        let mut session = Self::connect_peer(peer, until)?;
        session.verify_attachment(deployment, until)?;
        Ok(session)
    }

    fn verify_attachment(&mut self, deployment: &Deployment, until: Instant) -> Result<(), Error> {
        self.transaction(
            until,
            "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            READ_SETTINGS,
            |tx| {
                inspect_deployment(tx, deployment)?;
                verify_attach_format(tx)
            },
        )
    }

    #[cfg(any(test, feature = "unix-control"))]
    fn connect_peer(peer: PeerStartup<'_>, until: Instant) -> Result<Self, Error> {
        let PeerStartup {
            path,
            config,
            allowance,
        } = peer;
        validate(
            config.get_user().is_some()
                && config.get_dbname().is_some()
                && config.get_ssl_mode() == SslMode::Disable,
        )?;
        let runtime = Self::runtime()?;
        let (client, connection) = within(&runtime, until, async {
            if let Some(allowance) = allowance {
                allowance.begin(until)?;
            }
            let stream = UnixStream::connect(path)
                .await
                .map_err(|_| Error::ControlUnacknowledged)?;
            // Includes startup/authentication through ReadyForQuery; no DNS,
            // connector thread, internal socket clone, or driver task.
            Ok(config.connect_raw(stream, NoTls).await?)
        })?;
        Ok(Self::new(runtime, client, connection))
    }

    fn runtime() -> Result<Runtime, Error> {
        Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .map_err(|_| Error::ControlUnacknowledged)
    }

    fn new<S, T>(
        runtime: Runtime,
        client: tokio_postgres::Client,
        mut connection: Connection<S, T>,
    ) -> Self
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
        T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self {
            client,
            drive: Box::new(move |cx| connection.poll_message(cx)),
            runtime,
        }
    }

    fn begin(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
    ) -> Result<Exchange<'_>, Error> {
        // Stock async Transaction drops by queuing a rollback. Use explicit
        // isolation/settings instead, with no drop exchange.
        let mut exchange = Exchange {
            session: self,
            until,
        };
        exchange.batch(start)?;
        exchange.batch(settings)?;
        Ok(exchange)
    }

    fn transaction<T>(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
        decide: impl FnOnce(&mut Exchange<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut exchange = self.begin(until, start, settings)?;
        match decide(&mut exchange) {
            Ok(value) => {
                exchange.commit()?;
                Ok(value)
            }
            Err(
                error @ (Error::Rejected(_) | Error::PlacementDenied(_) | Error::UnsupportedFormat),
            ) => {
                exchange.batch("ROLLBACK")?;
                Err(error)
            }
            Err(_) => Err(Error::ControlUnacknowledged),
        }
    }
}

struct Exchange<'a> {
    session: &'a mut Session,
    until: Instant,
}

impl Exchange<'_> {
    fn commit(&mut self) -> Result<(), Error> {
        // Stock batch_execute waits through the COMMIT's ReadyForQuery.
        self.batch("COMMIT")
    }

    fn drive<T>(
        &mut self,
        request: impl AsyncFnOnce(&tokio_postgres::Client) -> Result<T, tokio_postgres::Error>,
    ) -> Result<T, Error> {
        let Session {
            runtime,
            client,
            drive,
        } = &mut self.session;
        let mut request = pin!(request(client));
        within(
            runtime,
            self.until,
            poll_fn(|cx| {
                // Nothing is spawned. Only this exchange can drive the socket.
                match drive(cx) {
                    Poll::Ready(Some(Ok(_))) => cx.waker().wake_by_ref(),
                    Poll::Ready(Some(Err(_)) | None) => {
                        return Poll::Ready(Err(Error::ControlUnacknowledged));
                    }
                    Poll::Pending => (),
                }
                request
                    .as_mut()
                    .poll(cx)
                    .map(|result| result.map_err(Error::from))
            }),
        )
    }

    fn batch(&mut self, sql: &str) -> Result<(), Error> {
        self.drive(async |client: &tokio_postgres::Client| client.batch_execute(sql).await)
            .map_err(|_| Error::ControlUnacknowledged)
    }
}

impl TransactionSql for Exchange<'_> {
    fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error> {
        self.drive(async |client: &tokio_postgres::Client| client.query(sql, params).await)
    }
    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error> {
        self.drive(async |client: &tokio_postgres::Client| client.query_opt(sql, params).await)
    }
    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error> {
        self.drive(async |client: &tokio_postgres::Client| client.query_one(sql, params).await)
    }
    fn prepare(&mut self, sql: &str) -> Result<Statement, Error> {
        self.drive(async |client: &tokio_postgres::Client| client.prepare(sql).await)
    }
    fn execute(
        &mut self,
        sql: &(impl ToStatement + ?Sized),
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, Error> {
        self.drive(async |client: &tokio_postgres::Client| client.execute(sql, params).await)
    }
    fn batch_execute(&mut self, sql: &str) -> Result<(), Error> {
        self.batch(sql)
    }
}

#[cfg(test)]
mod tests;
