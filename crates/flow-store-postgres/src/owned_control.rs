//! Native control owner exposed only to Unix evidence tests.

use super::*;
use postgres::{Statement, ToStatement};
use std::{
    future::{Future, poll_fn},
    path::Path,
    pin::{Pin, pin},
    task::Poll,
    time::Instant,
};
use tokio::{
    net::UnixStream,
    runtime::{Builder, Runtime},
    time::timeout_at,
};
use tokio_postgres::{Config, Connection, NoTls, config::SslMode, tls::NoTlsStream};

mod acceptance;
pub use acceptance::{Acceptance, CompletionDeadlines};

struct Session {
    client: tokio_postgres::Client,
    connection: Connection<UnixStream, NoTlsStream>,
    runtime: Runtime,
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
    pub fn attach(
        path: &Path,
        config: &Config,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        let session = Session::attach(path, config, &deployment, until)?;
        Ok(Self {
            deployment,
            session: Some(session),
        })
    }

    pub fn renew(&mut self, fence: &Fence, lease_ms: u32, until: Instant) -> Result<i64, Error> {
        // Take first: a timed-out, disconnected, or unwinding exchange cannot
        // leave a client or driver available for a later call.
        let mut session = self.session.take().ok_or(Error::ControlUnacknowledged)?;
        let result = renewal::validate_request(fence, lease_ms).and_then(|()| {
            session.transaction(
                until,
                "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
                WRITE_SETTINGS,
                |tx| {
                    lock_active_deployment(tx, &self.deployment)?;
                    renewal::decide(tx, &self.deployment, fence, lease_ms)
                },
            )
        });
        // A definitive rejection is distinct from losing the command/rollback
        // response, but neither permits continuing with this authority.
        if result.is_ok() {
            self.session = Some(session);
        }
        result
    }
}

/// Fixture only. Uses a fresh connection for one ordinary claim, from attach
/// through final acknowledgment. The caller must reserve its task and SQL/FD
/// capacity before calling. A decision ACK does not acknowledge backend exit;
/// an unacknowledged exchange also leaves the task outcome unknown.
pub fn claim_ordinary_once(
    path: &Path,
    config: &Config,
    deployment: &Deployment,
    id: &InvocationId,
    worker: &str,
    lease_ms: u32,
    until: Instant,
) -> Result<Option<Admission>, Error> {
    let Some(request) =
        protected::ClaimRequest::new(id, worker, lease_ms, protected::ClaimRoute::Ordinary)?
    else {
        return Ok(None);
    };
    let mut session = Session::attach(path, config, deployment, until)?;
    session.transaction(
        until,
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
        WRITE_SETTINGS,
        |tx| {
            lock_active_deployment(tx, deployment)?;
            request.decide(tx, deployment)
        },
    )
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
    path: &Path,
    config: &Config,
    mode: FixtureMode,
    until: Instant,
    settings: &str,
    decide: impl FnOnce(&mut dyn FixtureSql) -> Result<T, E>,
) -> Result<T, E> {
    let start = match mode {
        FixtureMode::Publish => "START TRANSACTION ISOLATION LEVEL READ COMMITTED",
        FixtureMode::Discover => "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    };
    let mut session = Session::connect(path, config, until)?;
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
    path: &Path,
    config: &Config,
    admission: &Admission,
    confirmed_until_ms: i64,
    until: Instant,
    allocate: impl FnOnce(&mut dyn FixtureSql, i64) -> Result<(), E>,
) -> Result<(), E> {
    let fence = &admission.fence;
    validate(valid_fence(fence) && admission.invocation.id == fence.invocation)?;
    let mut session = Session::attach(path, config, &fence.deployment, until)?;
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
    fn attach(
        path: &Path,
        config: &Config,
        deployment: &Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        validate(valid_deployment(deployment))?;
        let mut session = Self::connect(path, config, until)?;
        session.transaction(
            until,
            "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            READ_SETTINGS,
            |tx| {
                inspect_deployment(tx, deployment)?;
                verify_attach_format(tx)
            },
        )?;
        Ok(session)
    }

    fn connect(path: &Path, config: &Config, until: Instant) -> Result<Self, Error> {
        validate(
            config.get_user().is_some()
                && config.get_dbname().is_some()
                && config.get_ssl_mode() == SslMode::Disable,
        )?;
        let runtime = Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .map_err(|_| Error::ControlUnacknowledged)?;
        let (client, connection) = within(&runtime, until, async {
            let stream = UnixStream::connect(path)
                .await
                .map_err(|_| Error::ControlUnacknowledged)?;
            // Includes startup/authentication through ReadyForQuery; no DNS,
            // connector thread, internal socket clone, or driver task.
            Ok(config.connect_raw(stream, NoTls).await?)
        })?;
        Ok(Self {
            runtime,
            client,
            connection,
        })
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
            connection,
        } = &mut self.session;
        let mut request = pin!(request(client));
        within(
            runtime,
            self.until,
            poll_fn(|cx| {
                // Nothing is spawned. Only this exchange can drive the socket.
                match Pin::new(&mut *connection).poll_message(cx) {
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
