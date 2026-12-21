//! Shared trust checks for owner-provisioned PostgreSQL operators.
use flow_model::Error;
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use postgres::{Client, Config, NoTls, config::SslMode};
use serde::Deserialize;
use std::{
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::PathBuf,
    time::Duration,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SocketReader {
    pub(crate) socket_dir: PathBuf,
    pub(crate) socket_owner_uid: u32,
    pub(crate) port: u16,
    pub(crate) database: String,
    pub(crate) reader_role: String,
}

fn pg_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

impl SocketReader {
    pub(crate) fn is_valid(&self) -> bool {
        self.socket_dir.is_absolute()
            && self.port != 0
            && pg_name(&self.database)
            && pg_name(&self.reader_role)
    }

    fn connect_local(
        &self,
        application: &str,
        source: Error,
        read_only: bool,
    ) -> Result<Client, Error> {
        let socket = self.socket_dir.join(format!(".s.PGSQL.{}", self.port));
        trusted_parents(&socket, self.socket_owner_uid).map_err(|_| source)?;
        let dir = fs::symlink_metadata(&self.socket_dir).map_err(|_| source)?;
        let endpoint = fs::symlink_metadata(&socket).map_err(|_| source)?;
        if !dir.is_dir()
            || !endpoint.file_type().is_socket()
            || dir.uid() != self.socket_owner_uid
            || endpoint.uid() != self.socket_owner_uid
            || !match (dir.mode() & 0o7777, endpoint.mode() & 0o7777) {
                (0o700, 0o700) => true,
                (0o750, 0o770) => dir.gid() == endpoint.gid(),
                _ => false,
            }
        {
            return Err(source);
        }

        // No DSN, password, service file, PG* defaults or network fallback.
        // The owner provisions local peer authentication and the SQL grants.
        Config::new()
            .host_path(&self.socket_dir)
            .port(self.port)
            .dbname(&self.database)
            .user(&self.reader_role)
            .ssl_mode(SslMode::Disable)
            .application_name(application)
            .notice_callback(|_| ())
            .connect_timeout(Duration::from_secs(3))
            .options(&format!(
                "-c search_path=pg_catalog -c default_transaction_read_only={} \
                 -c statement_timeout=5000 -c lock_timeout=2000",
                if read_only { "on" } else { "off" },
            ))
            .connect(NoTls)
            .map_err(|_| source)
    }

    pub(crate) fn connect_owner(&self, application: &str, source: Error) -> Result<Client, Error> {
        if !self.is_valid() {
            return Err(source);
        }
        self.connect_local(application, source, false)
    }

    pub(crate) fn connect(&self, application: &str, source: Error) -> Result<Client, Error> {
        let mut client = self.connect_local(application, source, true)?;
        if !is_read_only_role(&mut client, &self.reader_role, &self.database).map_err(|_| source)? {
            return Err(source);
        }
        Ok(client)
    }
}

pub(crate) fn is_read_only_role(
    client: &mut Client,
    role: &str,
    database: &str,
) -> Result<bool, postgres::Error> {
    // Reject obvious owner/admin configurations, without treating this
    // check as a substitute for the owner's least-privilege grants.
    client.batch_execute("SET search_path TO pg_catalog")?;
    client
        .query_one(
            "SELECT EXISTS (
                SELECT 1 FROM pg_catalog.pg_roles r
                WHERE r.rolname::text = $1 AND current_user = r.rolname
                  AND session_user = r.rolname AND r.rolcanlogin
                  AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole
                           OR r.rolreplication OR r.rolbypassrls)
                  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members
                                  WHERE member = r.oid)
            ) AND current_database()::text = $2
              AND inet_client_addr() IS NULL AND inet_server_addr() IS NULL
              AND current_setting('transaction_read_only') = 'on'
              AND NOT has_database_privilege(current_database(), 'CREATE,TEMP')
              AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace n
                              WHERE has_schema_privilege(n.oid, 'CREATE'))
              AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n
                  ON n.oid = c.relnamespace
                WHERE n.nspname IN ('flow_native_v1', 'flow_native_v2') AND c.relkind IN ('r','p','v','m','f')
                  AND (has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
                       OR has_any_column_privilege(c.oid, 'INSERT,UPDATE,REFERENCES'))
              )",
            &[&role, &database],
        )
        .and_then(|row| row.try_get(0))
}
