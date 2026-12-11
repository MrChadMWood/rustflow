//! Owner-only export from a dedicated, already initialized local PostgreSQL preview.
use super::*;
use crate::private_postgres_reader::SocketReader;
use flow_store_postgres::PostgresTasks;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u32,
    namespace: String,
    incarnation: String,
    socket_dir: PathBuf,
    socket_owner_uid: u32,
    port: u16,
    database: String,
    owner_role: String,
    archive: PathBuf,
}

pub(super) fn execute(enroll: bool, args: &[OsString]) -> Result<Value, Error> {
    let (profile, limit) = match args {
        [profile] if enroll => (profile, None),
        [profile, flag, limit] if !enroll && flag == "--limit" => {
            let limit = limit
                .to_str()
                .and_then(|word| word.parse::<u32>().ok())
                .filter(|limit| (1..=MAX_DISCOVERY_PAGE).contains(limit))
                .ok_or(CONFIG)?;
            (profile, Some(limit))
        }
        _ => return Err(CONFIG),
    };
    let uid = rustix::process::geteuid().as_raw();
    let profile: Profile =
        read_private_config(Path::new(profile), uid, 8192).map_err(|_| CONFIG)?;
    if profile.version != 1 || !valid_key(&profile.namespace) || !valid_key(&profile.incarnation) {
        return Err(CONFIG);
    }
    trusted_parents(&profile.archive, uid).map_err(|_| CONFIG)?;
    let source = Error("HISTORY_POSTGRES_SOURCE_UNAVAILABLE");
    let client = SocketReader {
        socket_dir: profile.socket_dir,
        socket_owner_uid: profile.socket_owner_uid,
        port: profile.port,
        database: profile.database,
        reader_role: profile.owner_role,
    }
    .connect_owner("rustflow_local_history", source)?;
    let deployment = Deployment {
        namespace: profile.namespace,
        incarnation: profile.incarnation,
    };
    let store = PostgresTasks::attach(client, deployment).map_err(|_| source)?;
    if let Some(limit) = limit {
        match store.export_local_history(&profile.archive, limit) {
            Ok(Some(manifest)) => Ok(json!({"status":"acknowledged","manifest":manifest})),
            Ok(None) => Ok(json!({"status":"no_work"})),
            Err(_) => Err(Error("HISTORY_EXPORT_UNCONFIRMED")),
        }
    } else {
        store
            .enroll_local_history(&profile.archive)
            .map_err(|_| Error("HISTORY_ENROLL_UNCONFIRMED"))?;
        Ok(json!({"status":"enrolled"}))
    }
}
