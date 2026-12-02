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

impl Session {
    fn attach(
        path: &Path,
        config: &Config,
        deployment: &Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        validate(
            valid_deployment(deployment)
                && config.get_user().is_some()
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
        let mut session = Session {
            runtime,
            client,
            connection,
        };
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

    fn transaction<T>(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
        decide: impl FnOnce(&mut Exchange<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        // The stock async Transaction drops by queuing a rollback. Use the
        // same explicit isolation/settings instead, with no drop exchange.
        let mut exchange = Exchange {
            session: self,
            until,
        };
        exchange.batch(start)?;
        exchange.batch(settings)?;
        match decide(&mut exchange) {
            Ok(value) => {
                // batch_execute waits through the COMMIT's ReadyForQuery.
                exchange.batch("COMMIT")?;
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
