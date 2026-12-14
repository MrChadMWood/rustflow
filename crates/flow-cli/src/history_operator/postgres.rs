//! Owner-only history operations for a dedicated PostgreSQL preview.
use super::*;
use crate::private_postgres_reader::SocketReader;
use flow_store::native_history::MAX_PACK_BATCHES;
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

enum Operation<'a> {
    Enroll,
    Export(u32),
    ReadAck(AckSelector<'a>),
    Pack(&'a Path),
    PackPage(&'a Path, &'a str),
}

enum AckSelector<'a> {
    Batch(&'a str),
    Commit(&'a str),
}

pub(super) fn execute(mode: &std::ffi::OsStr, args: &[OsString]) -> Result<Value, Error> {
    let (profile, operation) = match (mode.to_str(), args) {
        (Some("enroll-postgres"), [profile]) => (profile, Operation::Enroll),
        (Some("pack-postgres"), [profile, acks]) => (profile, Operation::Pack(Path::new(acks))),
        (Some("pack-postgres-page"), [profile, directory, page]) => (
            profile,
            Operation::PackPage(Path::new(directory), page.to_str().ok_or(CONFIG)?),
        ),
        (Some("export-next-postgres"), [profile, flag, limit]) if flag == "--limit" => {
            let limit = limit
                .to_str()
                .and_then(|word| word.parse::<u32>().ok())
                .filter(|limit| (1..=MAX_DISCOVERY_PAGE).contains(limit))
                .ok_or(CONFIG)?;
            (profile, Operation::Export(limit))
        }
        (Some("read-ack-postgres"), [profile, id]) => (
            profile,
            Operation::ReadAck(AckSelector::Batch(
                id.to_str()
                    .filter(|id| flow_model::native_task::valid_digest(id))
                    .ok_or(Error("INVALID_HISTORY_BATCH_SELECTION"))?,
            )),
        ),
        (Some("read-ack-postgres"), [profile, flag, commit]) if flag == "--commit" => (
            profile,
            Operation::ReadAck(AckSelector::Commit(
                commit
                    .to_str()
                    .filter(|id| valid_key(id))
                    .ok_or(Error("INVALID_HISTORY_COMMIT_SELECTION"))?,
            )),
        ),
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
    match operation {
        Operation::Export(limit) => match store.export_local_history(&profile.archive, limit) {
            Ok(Some(manifest)) => Ok(json!({"status":"acknowledged","manifest":manifest})),
            Ok(None) => Ok(json!({"status":"no_work"})),
            Err(_) => Err(Error("HISTORY_EXPORT_UNCONFIRMED")),
        },
        Operation::Enroll => {
            store
                .enroll_local_history(&profile.archive)
                .map_err(|_| Error("HISTORY_ENROLL_UNCONFIRMED"))?;
            Ok(json!({"status":"enrolled"}))
        }
        Operation::Pack(path) => {
            let acks = packed::read_acks(path, uid, MAX_PACK_BATCHES)?;
            let pack = store
                .pack_local_history(&profile.archive, &acks)
                .map_err(|_| Error("HISTORY_PACK_UNCONFIRMED"))?;
            Ok(json!({"status":"packed","layout":pack.layout,"parquet":pack.parquet}))
        }
        Operation::PackPage(directory, id) => {
            let page = pack_page::PackPage::open(directory, id, uid)?;
            let pack = store
                .pack_local_history(&profile.archive, &page.manifests)
                .map_err(|_| Error("HISTORY_PACK_UNCONFIRMED"))?;
            Ok(
                json!({"status":"packed","layout":pack.layout,"parquet":pack.parquet,
                "page":id,"next":page.next,"manifests":page.manifests,"removal_authority":false}),
            )
        }
        Operation::ReadAck(selector) => {
            let (id, manifest) = match selector {
                AckSelector::Batch(id) => store
                    .read_local_history_ack(&profile.archive, id)
                    .map(|manifest| (id.to_owned(), manifest)),
                AckSelector::Commit(commit) => {
                    store.read_local_history_ack_by_commit(&profile.archive, commit)
                }
            }
            .map_err(|_| Error("HISTORY_ACK_UNCONFIRMED"))?;
            Ok(json!({"status":"acknowledged","batch_id":id,"manifest":manifest}))
        }
    }
}
