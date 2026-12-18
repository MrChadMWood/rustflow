//! Stock PostgreSQL destination for strict ordered delivery of one exact
//! accepted landing, usually on another host.
//!
//! The destination effect (the verified landing bytes) and its receipt commit
//! in one destination transaction keyed by the stable native operation. The
//! writer role owns the destination schema. A separate lookup role with
//! SELECT-only access reattaches to that receipt after an ambiguous reply.
//! No destination call is ever retried here; native admission and holds
//! decide whether a call may happen at all.

use super::*;
use ::postgres::{
    Client, Config, IsolationLevel, NoTls,
    config::{Host, SslMode},
};
use flow_model::{
    Error as ModelError,
    native_consumption::{
        ConsumptionConfirmation, ProtectedConsumptionIntent, ReconcileConsumption,
    },
    native_selection::CaptureSelection,
    protected_admission::WriteScope,
};
use flow_runtime::{
    capture_inbox::LandingDestination,
    protected_consumption::{DestinationLookup, DestinationReconciliation, ProtectedDestination},
};
use std::{env, sync::mpsc, thread};

/// Writer (schema owner) and separate read-only lookup role, keyword DSNs.
pub(super) const WRITER_DSN: &str = "RUSTFLOW_DESTINATION_POSTGRES_DSN";
pub(super) const LOOKUP_DSN: &str = "RUSTFLOW_DESTINATION_LOOKUP_DSN";

const FORMAT: i32 = 1;
const RECEIPT_DOMAIN: &str = "rustflow/destination-postgres/receipt/v1";
const CONNECT_LIMIT: Duration = Duration::from_secs(5);
const WRITE_LIMIT: Duration = Duration::from_secs(6);
const READ_LIMIT: Duration = Duration::from_secs(4);
const UNCONFIRMED: ModelError = ModelError("DESTINATION_POSTGRES_UNCONFIRMED");
const MAX_STORED_BYTES: usize = 192 * 1024;

const DDL: &str = "
CREATE SCHEMA rustflow_destination_v1;
CREATE TABLE rustflow_destination_v1.format (
    singleton boolean PRIMARY KEY CHECK (singleton),
    version integer NOT NULL
);
CREATE TABLE rustflow_destination_v1.binding (
    scope_digest text PRIMARY KEY,
    writes text NOT NULL
);
CREATE TABLE rustflow_destination_v1.receipt (
    operation text PRIMARY KEY,
    scope_digest text NOT NULL REFERENCES rustflow_destination_v1.binding,
    intent text NOT NULL,
    confirmation text NOT NULL,
    UNIQUE (operation, scope_digest)
);
CREATE TABLE rustflow_destination_v1.delivery (
    operation text NOT NULL,
    ordinal integer NOT NULL CHECK (ordinal >= 0),
    scope_digest text NOT NULL,
    materialization text NOT NULL,
    body bytea NOT NULL,
    PRIMARY KEY (operation, ordinal),
    UNIQUE (scope_digest, materialization),
    FOREIGN KEY (operation, scope_digest)
        REFERENCES rustflow_destination_v1.receipt (operation, scope_digest)
);
INSERT INTO rustflow_destination_v1.format VALUES (true, 1);
";

/// A validated destination endpoint. Secrets stay in the process environment;
/// diagnostics never include the DSN, SQL, intent or receipt bytes.
#[derive(Clone)]
pub(super) struct Endpoint(Config);

impl Endpoint {
    pub(super) fn from_env(name: &str) -> Result<Self> {
        Self::parse(&env::var(name).map_err(|_| Error::InboxConfig)?)
    }

    /// One keyword DSN with exactly one host: an absolute Unix socket
    /// directory or a TCP host name/address. No URI, host list, `hostaddr`,
    /// server options or TLS request; the connector does not negotiate TLS.
    pub(super) fn parse(dsn: &str) -> Result<Self> {
        let dsn = dsn.trim_start();
        if dsn.len() > 8192 || dsn.starts_with("postgres://") || dsn.starts_with("postgresql://") {
            return Err(Error::InboxConfig);
        }
        let parsed: Config = dsn.parse().map_err(|_| Error::InboxConfig)?;
        let [host] = parsed.get_hosts() else {
            return Err(Error::InboxConfig);
        };
        let valid_host = match host {
            Host::Unix(path) => {
                path.is_absolute() && !path.as_os_str().as_encoded_bytes().contains(&b',')
            }
            Host::Tcp(name) => {
                !name.is_empty()
                    && name.len() <= 253
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':'))
            }
        };
        if !valid_host
            || !parsed.get_hostaddrs().is_empty()
            || parsed.get_options().is_some()
            || parsed.get_ssl_mode() == SslMode::Require
        {
            return Err(Error::InboxConfig);
        }
        let (Some(db), Some(user)) = (parsed.get_dbname(), parsed.get_user()) else {
            return Err(Error::InboxConfig);
        };
        if db.len() > 63
            || [db, user]
                .iter()
                .any(|v| v.trim().is_empty() || v.contains('\0'))
        {
            return Err(Error::InboxConfig);
        }
        let port = match parsed.get_ports() {
            [] => 5432,
            [port] if *port != 0 => *port,
            _ => return Err(Error::InboxConfig),
        };
        let mut config = Config::new();
        match host {
            Host::Unix(path) => config.host_path(path),
            Host::Tcp(name) => config.host(name),
        };
        config
            .port(port)
            .dbname(db)
            .user(user)
            .ssl_mode(SslMode::Disable)
            .connect_timeout(CONNECT_LIMIT)
            .keepalives(true)
            .keepalives_idle(Duration::from_secs(5))
            .application_name("rustflow-destination")
            .notice_callback(|_| ());
        if let Some(password) = parsed.get_password() {
            config.password(password);
        }
        Ok(Self(config))
    }

    fn config(&self, read_only: bool) -> Config {
        let mut config = self.0.clone();
        config.options(if read_only {
            "-c statement_timeout=4000 -c lock_timeout=2000 -c default_transaction_read_only=on"
        } else {
            "-c statement_timeout=5000 -c lock_timeout=3000 -c idle_in_transaction_session_timeout=30000"
        });
        config
    }
}

/// Run one connection and its work on a helper thread under a hard limit.
/// After the limit the helper is abandoned: its late result is never used,
/// and nothing is retried. The destination may still commit a sent COMMIT.
fn bounded<T: Send + 'static>(
    config: Config,
    limit: Duration,
    work: impl FnOnce(&mut Client) -> Option<T> + Send + 'static,
) -> Option<T> {
    let (send, receive) = mpsc::sync_channel(1);
    thread::Builder::new()
        .spawn(move || {
            let result = config
                .connect(NoTls)
                .ok()
                .and_then(|mut client| work(&mut client));
            let _ = send.send(result);
        })
        .ok()?;
    receive.recv_timeout(limit).ok().flatten()
}

fn encoded_writes(writes: &WriteSet) -> String {
    let scopes: Vec<_> = writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map(|p| p.as_str()),
            ),
            WriteScope::Resource(id) => ("resource", id.as_str(), None),
        })
        .collect();
    serde_json::to_string(&(writes.namespace().as_str(), scopes)).expect("bounded write set")
}

/// The destination binding of one native consumption scope and write set.
#[derive(Clone)]
struct Binding {
    scope_digest: String,
    writes: WriteSet,
    encoded_writes: String,
}

impl Binding {
    fn new(scope: &ConsumptionScope, writes: &WriteSet) -> Self {
        Self {
            scope_digest: scope.digest(),
            writes: writes.clone(),
            encoded_writes: encoded_writes(writes),
        }
    }

    /// The receipt binds the exact retained intent, scope, writes and every
    /// delivered body. Lookup recomputes it from the stored rows.
    fn confirmation(
        &self,
        intent: &ProtectedConsumptionIntent,
        raw_intent: &str,
        bodies: &[(&str, &[u8])],
    ) -> Option<ConsumptionConfirmation> {
        let delivered: Vec<_> = bodies
            .iter()
            .map(|(id, body)| (*id, blob_digest(body), body.len()))
            .collect();
        let receipt = blob_digest(
            &serde_json::to_vec(&(
                RECEIPT_DOMAIN,
                &self.scope_digest,
                &self.encoded_writes,
                raw_intent,
                delivered,
            ))
            .ok()?,
        );
        ConsumptionConfirmation::for_intent(intent, &receipt, bodies.len() as u64).ok()
    }

    /// Read and verify the one original receipt for this operation in a
    /// single read snapshot. `None` is not evidence of non-start.
    fn read_original(
        &self,
        client: &mut Client,
        intent: &ProtectedConsumptionIntent,
    ) -> Option<ConsumptionConfirmation> {
        let raw = intent.canonical_json();
        let mut tx = client
            .build_transaction()
            .isolation_level(IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .ok()?;
        let row = tx
            .query_opt(
                "SELECT r.intent, r.confirmation
                 FROM rustflow_destination_v1.receipt r
                 JOIN rustflow_destination_v1.binding b USING (scope_digest)
                 JOIN rustflow_destination_v1.format f ON f.singleton AND f.version = $4
                 WHERE r.operation = $1 AND b.scope_digest = $2 AND b.writes = $3",
                &[
                    &intent.operation(),
                    &self.scope_digest,
                    &self.encoded_writes,
                    &FORMAT,
                ],
            )
            .ok()??;
        let (stored_intent, stored): (String, String) = (row.get(0), row.get(1));
        let rows = tx
            .query(
                "SELECT ordinal, scope_digest, materialization, body
                 FROM rustflow_destination_v1.delivery WHERE operation = $1 ORDER BY ordinal",
                &[&intent.operation()],
            )
            .ok()?;
        tx.commit().ok()?;
        if stored_intent != raw || rows.len() != intent.inputs().len() {
            return None;
        }
        let mut bodies = Vec::with_capacity(rows.len());
        for ((ordinal, row), input) in rows.iter().enumerate().zip(intent.inputs()) {
            if row.get::<_, i32>(0) as usize != ordinal
                || row.get::<_, &str>(1) != self.scope_digest
                || row.get::<_, &str>(2) != input
            {
                return None;
            }
            bodies.push((input.as_str(), row.get::<_, &[u8]>(3)));
        }
        let expected = self.confirmation(intent, &raw, &bodies)?;
        (stored == expected.canonical_json()).then_some(expected)
    }
}

/// Provision the destination schema on first use (as its owner) and bind
/// one fresh native scope. A different or foreign schema is refused.
pub(super) fn initialize(
    writer: &Endpoint,
    scope: &ConsumptionScope,
    writes: &WriteSet,
) -> Result<()> {
    let binding = Binding::new(scope, writes);
    bounded(writer.config(false), WRITE_LIMIT, move |client| {
        let mut tx = client.transaction().ok()?;
        tx.batch_execute("SELECT pg_advisory_xact_lock(7234617825329311617)")
            .ok()?;
        let present: bool = tx
            .query_one(
                "SELECT to_regnamespace('rustflow_destination_v1') IS NOT NULL",
                &[],
            )
            .ok()?
            .get(0);
        if !present {
            tx.batch_execute(DDL).ok()?;
        }
        let owned: bool = tx
            .query_one(
                "SELECT n.nspowner = (SELECT oid FROM pg_roles WHERE rolname = current_user)
                     AND EXISTS (SELECT 1 FROM rustflow_destination_v1.format
                                 WHERE singleton AND version = $1)
                 FROM pg_namespace n WHERE n.nspname = 'rustflow_destination_v1'",
                &[&FORMAT],
            )
            .ok()?
            .get(0);
        if !owned {
            return None;
        }
        let inserted = tx
            .execute(
                "INSERT INTO rustflow_destination_v1.binding VALUES ($1, $2)
                 ON CONFLICT DO NOTHING",
                &[&binding.scope_digest, &binding.encoded_writes],
            )
            .ok()?;
        (inserted == 1).then_some(())?;
        tx.commit().ok()
    })
    .ok_or(Error::InboxConfig)
}

/// Read-only reattachment by the stable operation token. The connection is
/// opened per call, so an unavailable or denied lookup role yields no
/// observation and the native outcome stays held (UNKNOWN).
pub(super) struct Lookup {
    endpoint: Option<Endpoint>,
    binding: Binding,
    observed: Option<ProtectedConsumptionIntent>,
}

impl Lookup {
    pub(super) fn new(
        endpoint: Option<Endpoint>,
        scope: &ConsumptionScope,
        writes: &WriteSet,
    ) -> Self {
        Self {
            endpoint,
            binding: Binding::new(scope, writes),
            observed: None,
        }
    }

    fn lookup(&self, intent: &ProtectedConsumptionIntent) -> Option<ConsumptionConfirmation> {
        if intent.scope_digest() != self.binding.scope_digest {
            return None;
        }
        let endpoint = self.endpoint.as_ref()?;
        let binding = self.binding.clone();
        let intent = intent.clone();
        bounded(endpoint.config(true), READ_LIMIT, move |client| {
            check_lookup_role(client)?;
            binding.read_original(client, &intent)
        })
    }

    fn verify(
        &self,
        intent: &ProtectedConsumptionIntent,
        expected: &ConsumptionConfirmation,
    ) -> std::result::Result<(), ModelError> {
        match self.lookup(intent) {
            Some(actual) if &actual == expected => Ok(()),
            _ => Err(UNCONFIRMED),
        }
    }
}

/// The lookup session must be read-only, not a superuser and not a member of
/// the schema owner, with no write privilege on any destination table.
fn check_lookup_role(client: &mut Client) -> Option<()> {
    let row = client
        .query_one(
            "SELECT current_setting('transaction_read_only') = 'on'
                AND NOT r.rolsuper AND NOT r.rolbypassrls
                AND NOT pg_has_role(current_user, n.nspowner, 'MEMBER')
                AND NOT has_schema_privilege(current_user, n.oid, 'CREATE')
                AND NOT EXISTS (
                    SELECT 1 FROM pg_class c WHERE c.relnamespace = n.oid AND c.relkind = 'r'
                      AND has_table_privilege(current_user, c.oid,
                          'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER'))
             FROM pg_roles r, pg_namespace n
             WHERE r.rolname = current_user AND n.nspname = 'rustflow_destination_v1'",
            &[],
        )
        .ok()?;
    row.get::<_, bool>(0).then_some(())
}

impl DestinationLookup for Lookup {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.observed = None;
        if &self.binding.writes != writes {
            return None;
        }
        let confirmation = self.lookup(intent)?;
        self.observed = Some(intent.clone());
        Some(confirmation)
    }

    fn verify_confirmation(
        &mut self,
        confirmation: &ConsumptionConfirmation,
    ) -> std::result::Result<(), ModelError> {
        self.verify(self.observed.as_ref().ok_or(UNCONFIRMED)?, confirmation)
    }
}

impl DestinationReconciliation for Lookup {
    /// A verified original receipt proves the effect committed with it in
    /// one transaction. Absence is never treated as rollback.
    fn verify_final_outcome(
        &mut self,
        request: &ReconcileConsumption,
    ) -> std::result::Result<(), ModelError> {
        if self.binding.writes != request.held.hold.writes {
            return Err(UNCONFIRMED);
        }
        self.verify(&request.held.intent, &request.confirmation)
    }
}

/// The trusted dispatch adapter: one apply per fresh native grant.
pub(super) struct Destination {
    writer: Endpoint,
    lookup: Lookup,
    landings: Vec<(String, Vec<u8>)>,
}

impl Destination {
    pub(super) fn new(writer: Endpoint, lookup: Lookup) -> Self {
        Self {
            writer,
            lookup,
            landings: Vec::new(),
        }
    }
}

impl LandingDestination for Destination {
    fn prepare_landings(&mut self, landings: Vec<(String, Vec<u8>)>) -> bool {
        // Strict per-landing delivery only.
        let ok = landings.len() == 1
            && landings.iter().map(|(_, body)| body.len()).sum::<usize>() <= MAX_STORED_BYTES;
        self.landings = landings;
        ok
    }
}

impl DestinationLookup for Destination {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.lookup.lookup_original(intent, writes)
    }

    fn verify_confirmation(
        &mut self,
        confirmation: &ConsumptionConfirmation,
    ) -> std::result::Result<(), ModelError> {
        self.lookup.verify_confirmation(confirmation)
    }
}

impl ProtectedDestination for Destination {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.lookup.observed = None;
        if ProtectedConsumptionIntent::for_selection(selection, intent.operation())
            .ok()
            .as_ref()
            != Some(intent)
        {
            return None;
        }
        self.apply_verified(intent, writes)
    }
}

impl Destination {
    /// Commit the prepared landings and the receipt for this exact intent in
    /// one destination transaction. Called at most once per native grant.
    fn apply_verified(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        let binding = self.lookup.binding.clone();
        if &binding.writes != writes
            || intent.scope_digest() != binding.scope_digest
            || !self
                .landings
                .iter()
                .map(|(id, _)| id)
                .eq(intent.inputs().iter())
        {
            return None;
        }
        let raw = intent.canonical_json();
        let bodies: Vec<_> = self
            .landings
            .iter()
            .map(|(id, body)| (id.as_str(), body.as_slice()))
            .collect();
        let confirmation = binding.confirmation(intent, &raw, &bodies)?;
        let landings = self.landings.clone();
        let operation = intent.operation().to_owned();
        let encoded = confirmation.canonical_json();
        // One destination transaction: the effect rows and the receipt keyed
        // by the stable operation commit together or not at all. A second
        // call for the same operation fails on the receipt key; it never
        // adds a duplicate effect.
        let committed = bounded(self.writer.config(false), WRITE_LIMIT, move |client| {
            let mut tx = client.transaction().ok()?;
            let bound = tx
                .query_opt(
                    "SELECT 1 FROM rustflow_destination_v1.binding b
                     JOIN rustflow_destination_v1.format f ON f.singleton AND f.version = $3
                     WHERE b.scope_digest = $1 AND b.writes = $2 FOR SHARE OF b",
                    &[&binding.scope_digest, &binding.encoded_writes, &FORMAT],
                )
                .ok()?;
            bound?;
            tx.execute(
                "INSERT INTO rustflow_destination_v1.receipt VALUES ($1, $2, $3, $4)",
                &[&operation, &binding.scope_digest, &raw, &encoded],
            )
            .ok()?;
            for (ordinal, (id, body)) in landings.iter().enumerate() {
                tx.execute(
                    "INSERT INTO rustflow_destination_v1.delivery VALUES ($1, $2, $3, $4, $5)",
                    &[
                        &operation,
                        &(ordinal as i32),
                        &binding.scope_digest,
                        id,
                        body,
                    ],
                )
                .ok()?;
            }
            tx.commit().ok()
        });
        committed?;
        self.lookup.observed = Some(intent.clone());
        Some(confirmation)
    }
}

#[cfg(test)]
#[path = "remote_postgres_tests.rs"]
mod tests;
