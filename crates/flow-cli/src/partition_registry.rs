//! Owner-local partition declarations, separate from native task admission.
use crate::{observation_local_profile, private_operator_config::read_private_file};
use flow_model::{
    Error, Limits,
    asset::{self, AssetPayload, PartitionSpace},
    value,
};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const INVALID: Error = Error("INVALID_ORDINARY_PARTITION_REGISTRATION");

pub(super) fn execute(verb: &str, args: &[OsString], uid: u32) -> Result<Value, Error> {
    match (verb, args) {
        ("init-partitions", [registry, intent]) => {
            let path = Path::new(registry);
            let profile = observation_local_profile::load(path)?;
            flow_store::initialize(path, command_intent(intent)?, &profile)
        }
        ("register-partition", [registry, file, intent]) => {
            let path = Path::new(registry);
            let intent = command_intent(intent)?;
            let profile = observation_local_profile::load(path)?;
            let raw = read_private_file(Path::new(file), uid, profile.limits.bytes as u64)?;
            let input = flow_model::json::parse(&raw, profile.limits)?;
            value::exact_fields(input.as_object().ok_or(INVALID)?, &["kind", "payload"])?;
            let kind = input["kind"]
                .as_str()
                .filter(|kind| {
                    matches!(
                        *kind,
                        "partition_membership" | "partition_space" | "partition_mapping"
                    )
                })
                .ok_or(INVALID)?;
            let record = AssetPayload::parse(kind, &input["payload"], profile.limits)?
                .record(profile.limits)?;
            let mut store = flow_store::Store::open(path, &profile)?;
            let receipt = store.register_asset_record(&store.stamp(), intent, &record)?;
            Ok(json!({"record_id": record["record_id"], "receipt": receipt}))
        }
        _ => Err(INVALID),
    }
}

fn command_intent(intent: &OsString) -> Result<&str, Error> {
    intent
        .to_str()
        .filter(|intent| flow_model::identity::is_event_id("command", intent))
        .ok_or(INVALID)
}

pub(super) fn read_space(
    registry: &Path,
    workspace_id: &str,
    space_revision: &str,
) -> Result<PartitionSpace, Error> {
    asset::content_ref(space_revision, "partition_space")?;
    read_registered(registry, workspace_id, |snapshot, limits| {
        let record = snapshot.asset_record(space_revision)?;
        let AssetPayload::Partitions(space) = asset::parse_record(&record["record"], limits)?
        else {
            return Err(INVALID);
        };
        Ok(space)
    })
}

pub(super) fn read_registered<T>(
    registry: &Path,
    workspace_id: &str,
    read: impl FnOnce(&flow_store::Snapshot<'_>, Limits) -> Result<T, Error>,
) -> Result<T, Error> {
    if !flow_model::identity::is_event_id("workspace", workspace_id) {
        return Err(INVALID);
    }
    let profile = observation_local_profile::load(registry)?;
    let snapshot = flow_store::Snapshot::open(registry, &profile)?;
    let scope = snapshot.summary()?;
    if scope["workspace_id"] != workspace_id || scope.get("restoration").is_some() {
        return Err(Error("ORDINARY_PARTITION_REGISTRY_MISMATCH"));
    }
    read(&snapshot, profile.limits)
}
