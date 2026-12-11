//! One-shot export using an owner-provisioned Unix-socket reader.
use super::catalog::publish_postgres_installed;
use crate::{private_operator_config::read_private_config, private_postgres_reader::SocketReader};
use flow_model::{
    Error,
    native_task::{Deployment, InvocationId, valid_key},
};
use flow_store::native_task::{
    CatalogSuppliedInputSelection, MAX_CATALOG_INVOCATIONS, local_preview::valid_preview_asset_key,
    preview_materialization,
};
use flow_store_postgres::PostgresTasks;
use serde::Deserialize;
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

const INVALID: Error = Error("INVALID_CATALOG_POSTGRES_PROFILE");
const SOURCE: Error = Error("CATALOG_SOURCE_FAILED");
const SELECTION: Error = Error("CATALOG_SELECTION_UNAVAILABLE");
// Room for 64 exact triples with three maximum-length native keys each.
const MAX_PROFILE_BYTES: u64 = 32 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileInvocation {
    run: String,
    revision: String,
    task: String,
}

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
    #[serde(default)]
    invocations: Vec<ProfileInvocation>,
    supplied_inputs: Option<CatalogSuppliedInputSelection>,
}

impl Profile {
    fn load(path: &Path) -> Result<Self, Error> {
        let uid = rustix::process::geteuid().as_raw();
        let mut profile: Self =
            read_private_config(path, uid, MAX_PROFILE_BYTES).map_err(|_| INVALID)?;
        if profile.version != 1
            || !profile.reader().is_valid()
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
            || profile.supplied_inputs.as_ref().is_some_and(|pins| {
                profile.run != preview_materialization::RUN
                    || profile.assets.len() != 1
                    || !profile.invocations.is_empty()
                    || !pins.is_valid()
            })
        {
            return Err(SELECTION);
        }
        Ok(profile)
    }

    fn reader(&self) -> SocketReader {
        SocketReader {
            socket_dir: self.socket_dir.clone(),
            socket_owner_uid: self.socket_owner_uid,
            port: self.port,
            database: self.database.clone(),
            reader_role: self.reader_role.clone(),
        }
    }
}

pub(crate) fn execute(args: &[OsString]) -> Result<serde_json::Value, Error> {
    let [profile, destination] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let profile = Profile::load(Path::new(profile))?;
    let reader = profile.reader();
    let mut invocations: Vec<_> = profile
        .invocations
        .into_iter()
        .map(|point| InvocationId {
            run: point.run,
            revision: point.revision,
            task: point.task,
        })
        .collect();
    invocations.sort_unstable();
    if invocations.len() > MAX_CATALOG_INVOCATIONS
        || (!invocations.is_empty() && profile.run == preview_materialization::RUN)
        || invocations
            .iter()
            .any(|id| id.run != profile.run || !id.is_valid())
        || invocations.windows(2).any(|ids| ids[0] == ids[1])
    {
        return Err(SELECTION);
    }
    let mut client = reader.connect("rustflow_static_catalog", SOURCE)?;
    let deployment = Deployment {
        namespace: profile.namespace,
        incarnation: profile.deployment_incarnation,
    };
    let (read, points, supplied_inputs) = if let Some(selection) = &profile.supplied_inputs {
        let [asset] = profile.assets.as_slice() else {
            return Err(SELECTION);
        };
        let (read, proof) = PostgresTasks::read_catalog_export_with_supplied_inputs(
            &mut client,
            &deployment,
            &profile.run,
            asset,
            selection,
        )
        .map_err(|_| SELECTION)?;
        (read, Vec::new(), Some(proof))
    } else {
        let (read, points) = PostgresTasks::read_catalog_export(
            &mut client,
            &deployment,
            &profile.run,
            &profile.assets,
            &invocations,
        )
        .map_err(|_| SELECTION)?;
        (read, points, None)
    };
    drop(client);
    publish_postgres_installed(
        Path::new(destination),
        &profile.run,
        read,
        &invocations,
        &points,
        supplied_inputs,
    )
}
