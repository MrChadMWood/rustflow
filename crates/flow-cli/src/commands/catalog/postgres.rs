//! Source-only, one-shot export using an owner-provisioned Unix-socket reader.
use super::{Error, NativeBackend, Success, export_selected_with_invocations};
use crate::private_operator_config::read_private_config;
use ::postgres::{Client, Config, NoTls, config::SslMode};
use flow_model::native_task::{Deployment, valid_key};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::native_task::{local_preview::valid_preview_asset_key, preview_materialization};
use flow_store_postgres::PostgresTasks;
use serde::Deserialize;
use std::{
    ffi::OsString,
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    time::Duration,
};

const INVALID: Error = Error("INVALID_CATALOG_POSTGRES_PROFILE");
const SOURCE: Error = Error("CATALOG_SOURCE_FAILED");
const SELECTION: Error = Error("CATALOG_SELECTION_UNAVAILABLE");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u8,
    socket_dir: PathBuf,
    socket_owner_uid: u32,
    port: u16,
    database: String,
    reader_role: String,
    namespace: String,
    deployment_incarnation: String,
    run: String,
    assets: Vec<String>,
}

fn pg_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

impl Profile {
    fn load(path: &Path) -> Result<Self, Error> {
        let uid = rustix::process::geteuid().as_raw();
        let mut profile: Self = read_private_config(path, uid, 4096).map_err(|_| INVALID)?;
        if profile.version != 1
            || !profile.socket_dir.is_absolute()
            || profile.port == 0
            || !pg_name(&profile.database)
            || !pg_name(&profile.reader_role)
            || ![&profile.namespace, &profile.deployment_incarnation]
                .into_iter()
                .all(|key| valid_key(key))
        {
            return Err(INVALID);
        }
        profile.assets.sort_unstable();
        if !valid_key(&profile.run)
            || profile.assets.len() > 4
            || (!profile.assets.is_empty() && profile.run != preview_materialization::RUN)
            || profile
                .assets
                .iter()
                .any(|key| !valid_preview_asset_key(key))
            || profile.assets.windows(2).any(|keys| keys[0] == keys[1])
        {
            return Err(SELECTION);
        }
        Ok(profile)
    }

    fn connect(&self) -> Result<Client, Error> {
        let socket = self.socket_dir.join(format!(".s.PGSQL.{}", self.port));
        trusted_parents(&socket, self.socket_owner_uid).map_err(|_| SOURCE)?;
        let dir = fs::symlink_metadata(&self.socket_dir).map_err(|_| SOURCE)?;
        let endpoint = fs::symlink_metadata(&socket).map_err(|_| SOURCE)?;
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
            return Err(SOURCE);
        }

        // No DSN, password, service file, PG* defaults or network fallback.
        // The owner provisions local peer authentication and the SQL grants.
        let mut client = Config::new()
            .host_path(&self.socket_dir)
            .port(self.port)
            .dbname(&self.database)
            .user(&self.reader_role)
            .ssl_mode(SslMode::Disable)
            .application_name("rustflow_static_catalog")
            .connect_timeout(Duration::from_secs(3))
            .options(
                "-c search_path=pg_catalog -c default_transaction_read_only=on \
                 -c statement_timeout=5000 -c lock_timeout=2000",
            )
            .connect(NoTls)
            .map_err(|_| SOURCE)?;
        // Reject obvious owner/admin configurations, without treating this
        // check as a substitute for the owner's least-privilege grants.
        let allowed: bool = client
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
                    WHERE n.nspname = 'flow_native_v1' AND c.relkind IN ('r','p','v','m','f')
                      AND (has_table_privilege(c.oid, 'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
                           OR has_any_column_privilege(c.oid, 'INSERT,UPDATE,REFERENCES'))
                  )",
                &[&self.reader_role, &self.database],
            )
            .and_then(|row| row.try_get(0))
            .map_err(|_| SOURCE)?;
        if !allowed {
            return Err(SOURCE);
        }
        Ok(client)
    }
}

pub(super) fn execute(args: &[OsString]) -> Result<Success, Error> {
    let [profile, destination] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let profile = Profile::load(Path::new(profile))?;
    let mut client = profile.connect()?;
    let deployment = Deployment {
        namespace: profile.namespace,
        incarnation: profile.deployment_incarnation,
    };
    let (read, _) = PostgresTasks::read_catalog_export(
        &mut client,
        &deployment,
        &profile.run,
        &profile.assets,
        &[],
    )
    .map_err(|_| SELECTION)?;
    drop(client);
    export_selected_with_invocations(
        NativeBackend::Postgres,
        Path::new(destination),
        &profile.run,
        read,
        None,
        None,
        None,
    )
}
