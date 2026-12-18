//! Transport-owning native command sessions.

use super::*;
use postgres::Statement;
use std::{
    collections::HashMap,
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
    // Statements prepared on this connection, keyed by their fixed SQL text.
    // Each is prepared inside a transaction under the pg_catalog-only path.
    statements: HashMap<String, Statement>,
    catalog: Option<Statement>,
    // Format facts verified on this connection, valid only while every new
    // transaction observes the same catalog fingerprint.
    verified: Option<(Vec<u8>, u8)>,
    round_trips: u64,
}

/// Bound for distinct cached statements; later texts are prepared per use.
const STATEMENT_CACHE: usize = 256;

const SNAPSHOT_START: &str = "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY";
const COMMAND_START: &str = "START TRANSACTION ISOLATION LEVEL READ COMMITTED";

/// A digest of every catalog row that the strict format checks read, in the
/// native schema: the schema itself, its relations, columns, indexes,
/// constraints, triggers and functions, plus the trigger-firing role. Any
/// DDL that changes one of these rows writes a new row version (new `xmin`)
/// or a new OID, so a changed or replaced format changes the digest. It is a
/// change signal for a format already verified on this connection, never a
/// format proof by itself. No row (no native schema) never matches.
const CATALOG_FINGERPRINT: &str = "SELECT pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.concat_ws('|',
    n.oid::text || '.' || n.xmin::text,
    pg_catalog.current_setting('session_replication_role'),
    (SELECT pg_catalog.string_agg(c.oid::text || '.' || c.xmin::text, ',' ORDER BY c.oid)
       FROM pg_catalog.pg_class c WHERE c.relnamespace = n.oid),
    (SELECT pg_catalog.string_agg(a.attrelid::text || '.' || a.attnum::text || '.' || a.xmin::text, ','
              ORDER BY a.attrelid, a.attnum)
       FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
       WHERE c.relnamespace = n.oid AND a.attnum > 0),
    (SELECT pg_catalog.string_agg(i.indexrelid::text || '.' || i.xmin::text, ',' ORDER BY i.indexrelid)
       FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
       WHERE c.relnamespace = n.oid),
    (SELECT pg_catalog.string_agg(o.oid::text || '.' || o.xmin::text, ',' ORDER BY o.oid)
       FROM pg_catalog.pg_constraint o WHERE o.connamespace = n.oid),
    (SELECT pg_catalog.string_agg(t.oid::text || '.' || t.xmin::text, ',' ORDER BY t.oid)
       FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid = t.tgrelid
       WHERE c.relnamespace = n.oid),
    (SELECT pg_catalog.string_agg(f.oid::text || '.' || f.xmin::text, ',' ORDER BY f.oid)
       FROM pg_catalog.pg_proc f WHERE f.pronamespace = n.oid)), 'UTF8'))
  FROM pg_catalog.pg_namespace n WHERE n.nspname = 'flow_native_v1'";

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
    // Acceptance owners only: a definitive stale-fence refusal whose
    // rollback was acknowledged leaves the session idle and reusable.
    retain_on_stale: bool,
    // Acceptance owners only: a worker report waiting for the command
    // transaction that ends its attempt.
    report: Option<super::lifecycle::StagedReport>,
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
        session.transaction(until, SNAPSHOT_START, READ_SETTINGS, |tx| {
            inspect_deployment(tx, &deployment)?;
            check_format(tx)?;
            if !preview_materialization::has_marker(tx)? {
                return Err(Error::UnsupportedFormat);
            }
            Ok(())
        })?;
        Ok(Self {
            deployment,
            session: Some(session),
            retain_on_stale: false,
            report: None,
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
            retain_on_stale: false,
            report: None,
        })
    }

    /// Opt in to keep this owner after a definitive stale-fence refusal whose
    /// rollback was acknowledged. The session is idle; the refused fence
    /// stays refused and every later decision is fenced in its own
    /// transaction. Any other error still retires the owner.
    pub fn retain_after_stale_refusal(mut self) -> Self {
        self.retain_on_stale = true;
        self
    }

    /// Request/response waits issued by this owner's connection so far, or
    /// `None` once it is retired. Diagnostics and regression tests only.
    #[doc(hidden)]
    pub fn round_trips(&self) -> Option<u64> {
        self.session.as_ref().map(|session| session.round_trips)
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

    /// Claim a declared once-only local-preview task: retain its once guards
    /// and write reservation with the first and only admission.
    pub fn claim_preview_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        until: Instant,
    ) -> Result<Option<Admission>, Error> {
        validate(id.run == flow_store::native_task::local_preview::RUN)?;
        let Some(request) = protected::ClaimRequest::new(
            id,
            worker,
            lease_ms,
            protected::ClaimRoute::Once { gated: false },
        )?
        else {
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
        // The exact deployment check is the transaction's first statement.
        self.exchange(
            until,
            SNAPSHOT_START,
            READ_SETTINGS,
            INSPECT_DEPLOYMENT,
            decide,
        )
    }

    fn command<T>(
        &mut self,
        until: Instant,
        decide: impl FnOnce(&mut Exchange<'_>, &Deployment) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let staged = self.report.take();
        let mut applied = false;
        // The active deployment row is share-locked by the first statement.
        let result = self.exchange(
            until,
            COMMAND_START,
            WRITE_SETTINGS,
            LOCK_ACTIVE_DEPLOYMENT,
            |tx, deployment| {
                let value = decide(tx, deployment)?;
                // Same transaction as the transition that ended the attempt.
                if let Some(staged) = &staged {
                    applied = super::lifecycle::apply_report(tx, staged)?;
                }
                Ok(value)
            },
        );
        if !(applied && result.is_ok()) {
            self.report = staged;
        }
        result
    }

    fn exchange<T>(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
        deployment_check: &str,
        decide: impl FnOnce(&mut Exchange<'_>, &Deployment) -> Result<T, Error>,
    ) -> Result<T, Error> {
        // Take first: a timed-out, disconnected, or unwinding exchange cannot
        // leave a client or driver available for a later call.
        let mut session = self.session.take().ok_or(Error::ControlUnacknowledged)?;
        let deployment = &self.deployment;
        let lead = Lead {
            sql: deployment_check,
            params: &[&deployment.namespace, &deployment.incarnation],
        };
        let result = session.transaction_led(until, start, settings, lead, |tx, row| {
            row.ok_or(Rejection::Inactive)?;
            decide(tx, deployment)
        });
        // A definitive rejection is distinct from losing the command/rollback
        // response, but neither permits continuing with this authority. The
        // one opt-in exception is a stale-fence refusal: the fence, not the
        // worker's owner channel, lost its authority.
        if result.is_ok()
            || (self.retain_on_stale && matches!(result, Err(Error::Rejected(Rejection::Stale))))
        {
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
        retain_on_stale: false,
        report: None,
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
        FixtureMode::Publish => COMMAND_START,
        FixtureMode::Discover => SNAPSHOT_START,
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
    let mut tx = session.begin(until, COMMAND_START, WRITE_SETTINGS)?;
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
        self.transaction(until, SNAPSHOT_START, READ_SETTINGS, |tx| {
            inspect_deployment(tx, deployment)?;
            verify_attach_format(tx)
        })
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
            statements: HashMap::new(),
            catalog: None,
            verified: None,
            round_trips: 0,
        }
    }

    fn begin(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
    ) -> Result<Exchange<'_>, Error> {
        Ok(self.begin_led(until, start, settings, None)?.0)
    }

    /// Open a transaction and run `lead` as its first statement. With its
    /// statements cached, opening, the catalog fingerprint and `lead` are
    /// pipelined in one round trip; they execute in that order.
    fn begin_led(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
        lead: Option<Lead<'_>>,
    ) -> Result<(Exchange<'_>, Option<Row>), Error> {
        // Stock async Transaction drops by queuing a rollback. Use explicit
        // isolation/settings instead, with no drop exchange.
        let mut exchange = Exchange {
            session: self,
            until,
            catalog: None,
            snapshot: start == SNAPSHOT_START,
            local: 0,
            pending: 0,
        };
        // One simple query opens the transaction and sets its path. With
        // their statements cached, the catalog fingerprint and the lead are
        // pipelined behind it in the same round trip.
        let open = format!("{start}; {settings}");
        let fingerprint = exchange.session.catalog.clone();
        let lead_statement = lead
            .as_ref()
            .map(|lead| exchange.session.statements.get(lead.sql).cloned());
        let row = match (fingerprint, lead_statement, &lead) {
            (Some(fingerprint), None, _) => {
                exchange.catalog = exchange.open_with(&open, &fingerprint)?;
                None
            }
            (Some(fingerprint), Some(Some(statement)), Some(lead)) => {
                let (catalog, row) =
                    exchange.open_led(&open, &fingerprint, &statement, lead.params)?;
                exchange.catalog = catalog;
                row
            }
            (fingerprint, _, lead) => {
                // First use on this connection: prepare under the
                // pg_catalog-only path set by `open`, then execute.
                exchange.batch(&open)?;
                let fingerprint = match fingerprint {
                    Some(fingerprint) => fingerprint,
                    None => {
                        let prepared = exchange
                            .drive(async |client: &tokio_postgres::Client| {
                                client.prepare(CATALOG_FINGERPRINT).await
                            })
                            .map_err(|_| Error::ControlUnacknowledged)?;
                        exchange.session.catalog = Some(prepared.clone());
                        prepared
                    }
                };
                exchange.catalog = exchange
                    .drive(async |client: &tokio_postgres::Client| {
                        client.query_opt(&fingerprint, &[]).await
                    })
                    .and_then(|row| catalog_digest(row.as_ref()))
                    .map_err(|_| Error::ControlUnacknowledged)?;
                match lead {
                    Some(lead) => TransactionSql::query_opt(&mut exchange, lead.sql, lead.params)?,
                    None => None,
                }
            }
        };
        Ok((exchange, row))
    }

    /// Like `transaction`, with `lead` as the first statement; `decide`
    /// receives its row.
    fn transaction_led<T>(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
        lead: Lead<'_>,
        decide: impl FnOnce(&mut Exchange<'_>, Option<Row>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let (exchange, row) = self.begin_led(until, start, settings, Some(lead))?;
        exchange.finish(|tx| decide(tx, row))
    }

    fn transaction<T>(
        &mut self,
        until: Instant,
        start: &str,
        settings: &str,
        decide: impl FnOnce(&mut Exchange<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.begin(until, start, settings)?.finish(decide)
    }
}

/// A fixed first statement for a transaction, pipelined with its opening.
struct Lead<'a> {
    sql: &'a str,
    params: &'a [&'a (dyn ToSql + Sync)],
}

struct Exchange<'a> {
    session: &'a mut Session,
    until: Instant,
    // Catalog fingerprint observed by this transaction's first statement.
    catalog: Option<Vec<u8>>,
    // Only a read-only snapshot transaction may record verified facts: its
    // fingerprint and its catalog reads come from one MVCC snapshot.
    snapshot: bool,
    // Facts verified earlier in this transaction, and those of them that an
    // acknowledged snapshot commit may keep for the session.
    local: u8,
    pending: u8,
}

fn catalog_digest(row: Option<&Row>) -> Result<Option<Vec<u8>>, Error> {
    row.map(|row| row.try_get::<_, Vec<u8>>(0))
        .transpose()
        .map_err(Error::from)
}

/// Poll both requests from the first poll, in order, so both are sent before
/// either response is awaited. This pipelines two requests in one round trip.
async fn both<A, B>(first: impl Future<Output = A>, second: impl Future<Output = B>) -> (A, B) {
    let (mut first, mut second) = (pin!(first), pin!(second));
    let (mut a, mut b) = (None, None);
    poll_fn(|cx| {
        if a.is_none()
            && let Poll::Ready(value) = first.as_mut().poll(cx)
        {
            a = Some(value);
        }
        if b.is_none()
            && let Poll::Ready(value) = second.as_mut().poll(cx)
        {
            b = Some(value);
        }
        if a.is_some() && b.is_some() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    (a.expect("first request"), b.expect("second request"))
}

impl Exchange<'_> {
    fn finish<T>(mut self, decide: impl FnOnce(&mut Self) -> Result<T, Error>) -> Result<T, Error> {
        match decide(&mut self) {
            Ok(value) => {
                self.commit()?;
                Ok(value)
            }
            Err(
                error @ (Error::Rejected(_) | Error::PlacementDenied(_) | Error::UnsupportedFormat),
            ) => {
                self.batch("ROLLBACK")?;
                Err(error)
            }
            Err(_) => Err(Error::ControlUnacknowledged),
        }
    }

    fn commit(&mut self) -> Result<(), Error> {
        // Stock batch_execute waits through the COMMIT's ReadyForQuery.
        self.batch("COMMIT")?;
        // Only an acknowledged read-only snapshot makes its checks reusable.
        if let (true, Some(catalog)) = (self.pending != 0, self.catalog.take()) {
            match &mut self.session.verified {
                Some((seen, facts)) if *seen == catalog => *facts |= self.pending,
                verified => *verified = Some((catalog, self.pending)),
            }
        }
        Ok(())
    }

    fn open_with(&mut self, open: &str, fingerprint: &Statement) -> Result<Option<Vec<u8>>, Error> {
        let row = self
            .drive(async |client: &tokio_postgres::Client| {
                let (opened, row) = both(
                    client.batch_execute(open),
                    client.query_opt(fingerprint, &[]),
                )
                .await;
                opened.and(row)
            })
            .map_err(|_| Error::ControlUnacknowledged)?;
        catalog_digest(row.as_ref()).map_err(|_| Error::ControlUnacknowledged)
    }

    fn open_led(
        &mut self,
        open: &str,
        fingerprint: &Statement,
        lead: &Statement,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<(Option<Vec<u8>>, Option<Row>), Error> {
        let (catalog, row) = self
            .drive(async |client: &tokio_postgres::Client| {
                let (opened, (catalog, row)) = both(
                    client.batch_execute(open),
                    both(
                        client.query_opt(fingerprint, &[]),
                        client.query_opt(lead, params),
                    ),
                )
                .await;
                opened?;
                Ok((catalog?, row?))
            })
            .map_err(|_| Error::ControlUnacknowledged)?;
        Ok((
            catalog_digest(catalog.as_ref()).map_err(|_| Error::ControlUnacknowledged)?,
            row,
        ))
    }

    /// The cached statement for fixed SQL text, prepared on first use.
    fn statement(&mut self, sql: &str) -> Result<Statement, Error> {
        if let Some(statement) = self.session.statements.get(sql) {
            return Ok(statement.clone());
        }
        let statement =
            self.drive(async |client: &tokio_postgres::Client| client.prepare(sql).await)?;
        if self.session.statements.len() < STATEMENT_CACHE {
            self.session
                .statements
                .insert(sql.to_owned(), statement.clone());
        }
        Ok(statement)
    }

    fn drive<T>(
        &mut self,
        request: impl AsyncFnOnce(&tokio_postgres::Client) -> Result<T, tokio_postgres::Error>,
    ) -> Result<T, Error> {
        let Session {
            runtime,
            client,
            drive,
            round_trips,
            ..
        } = &mut self.session;
        // Each driven request waits for its responses: one network round trip.
        *round_trips += 1;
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
    // A query without parameters runs as one typed round trip (parse, bind,
    // execute) on the unnamed statement; others reuse a prepared statement.
    fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error> {
        if params.is_empty() {
            return self
                .drive(async |client: &tokio_postgres::Client| client.query_typed(sql, &[]).await);
        }
        let statement = self.statement(sql)?;
        self.drive(async |client: &tokio_postgres::Client| client.query(&statement, params).await)
    }
    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error> {
        if params.is_empty() {
            return self.drive(async |client: &tokio_postgres::Client| {
                client.query_typed_opt(sql, &[]).await
            });
        }
        let statement = self.statement(sql)?;
        self.drive(async |client: &tokio_postgres::Client| {
            client.query_opt(&statement, params).await
        })
    }
    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error> {
        if params.is_empty() {
            return self.drive(async |client: &tokio_postgres::Client| {
                client.query_typed_one(sql, &[]).await
            });
        }
        let statement = self.statement(sql)?;
        self.drive(async |client: &tokio_postgres::Client| {
            client.query_one(&statement, params).await
        })
    }
    fn prepare(&mut self, sql: &str) -> Result<Statement, Error> {
        self.statement(sql)
    }
    fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error> {
        let statement = self.statement(sql)?;
        self.execute_prepared(&statement, params)
    }
    fn execute_prepared(
        &mut self,
        statement: &Statement,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, Error> {
        self.drive(async |client: &tokio_postgres::Client| client.execute(statement, params).await)
    }
    fn batch_execute(&mut self, sql: &str) -> Result<(), Error> {
        self.batch(sql)
    }

    fn verified(&mut self, fact: Verified) -> bool {
        let bit = fact as u8;
        self.local & bit == bit
            || matches!(
                (&self.catalog, &self.session.verified),
                (Some(now), Some((seen, facts))) if now == seen && facts & bit == bit
            )
    }

    fn record_verified(&mut self, fact: Verified) {
        // A later check in the same transaction need not repeat this one.
        self.local |= fact as u8;
        if self.snapshot && self.catalog.is_some() {
            self.pending |= fact as u8;
        }
    }
}

#[cfg(test)]
mod tests;
