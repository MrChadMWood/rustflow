//! Nondefault deployment-owner association. Neither service account can
//! issue one, and neither the existing singleton row nor receipts are edited.
use super::{Binding, BindingConfig, CONFIG, CONFIG_LIMIT};
use flow_model::{Error, identity::blob_digest};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, Metadata, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const FORMAT: &str = "rustflow/private-orders-merge-pair/v1";
const LIMIT: u64 = 2 * CONFIG_LIMIT;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Provisioned {
    format: String,
    merge_db: PathBuf,
    device: u64,
    inode: u64,
    // The positions are the original and its one successor, not a group.
    bindings: [BindingConfig; 2],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publication: Option<Publication>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    profile: String,
    report: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sensor: Option<Sensor>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Sensor {
    pub trigger: String,
    pub native_db: PathBuf,
    pub artifact_root: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_predecessor: Option<flow_store::native_task::DailyPredecessorPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_declaration_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_pass: Option<flow_store::native_task::OrderedCapturePass>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_correction_pass: Option<flow_store::native_task::OrderedCapturePass>,
}

pub(super) fn validate_pair(original: &Binding, successor: &Binding) -> Result<(), Error> {
    if original.deployment != successor.deployment
        || original.intent.scope() != successor.intent.scope()
        || original.writes != successor.writes
        || original.roles != successor.roles
        || original.id == successor.id
        || original.intent.inputs() == successor.intent.inputs()
        || original.intent.operation() == successor.intent.operation()
        || original.identity == successor.identity
    {
        return Err(CONFIG);
    }
    Ok(())
}

pub(super) fn create(
    path: &Path,
    merge_db: &Path,
    target: &Metadata,
    bindings: [BindingConfig; 2],
    profile: String,
    report: &[u8],
    sensor: Option<Sensor>,
) -> Result<(), Error> {
    let bytes = serde_json::to_vec(&Provisioned {
        format: FORMAT.into(),
        merge_db: merge_db.into(),
        device: target.dev(),
        inode: target.ino(),
        bindings,
        publication: Some(Publication {
            profile,
            report: blob_digest(report),
            sensor,
        }),
    })
    .map_err(|_| CONFIG)?;
    if bytes.len() as u64 > LIMIT {
        return Err(CONFIG);
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| CONFIG)?;
    rustix::fs::fchown(&file, None, Some(rustix::fs::Gid::from_raw(target.gid())))
        .map_err(|_| CONFIG)?;
    file.write_all(&bytes).map_err(|_| CONFIG)?;
    rustix::fs::fchmod(&file, rustix::fs::Mode::from_raw_mode(0o440)).map_err(|_| CONFIG)?;
    file.sync_all().map_err(|_| CONFIG)
}

pub(super) struct Association {
    merge_db: PathBuf,
    device: u64,
    inode: u64,
    group: u32,
    original: Binding,
    successor: Binding,
    publication: Option<Publication>,
}

impl Association {
    pub(super) fn load(path: &Path, binding: &Binding) -> Result<Self, Error> {
        let pair = Self::read(path)?;
        pair.anchor(binding)?;
        Ok(pair)
    }

    pub(super) fn read(path: &Path) -> Result<Self, Error> {
        fn owner(meta: &Metadata) -> bool {
            meta.is_file() && meta.uid() == 0 && meta.mode() & 0o7777 == 0o440
        }
        trusted_parents(path, 0).map_err(|_| CONFIG)?;
        if !owner(&fs::symlink_metadata(path).map_err(|_| CONFIG)?) {
            return Err(CONFIG);
        }
        let flags = rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK;
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(flags.bits() as i32)
            .open(path)
            .map_err(|_| CONFIG)?;
        let meta = file.metadata().map_err(|_| CONFIG)?;
        if !owner(&meta) {
            return Err(CONFIG);
        }
        let mut bytes = Vec::new();
        file.take(LIMIT + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| CONFIG)?;
        if bytes.len() as u64 > LIMIT
            || bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{')
        {
            return Err(CONFIG);
        }
        let cfg: Provisioned = serde_json::from_slice(&bytes).map_err(|_| CONFIG)?;
        let [original, successor] = cfg.bindings.map(BindingConfig::bind);
        let (original, successor) = (original?, successor?);
        validate_pair(&original, &successor)?;
        if cfg.format != FORMAT {
            return Err(CONFIG);
        }
        Ok(Self {
            merge_db: cfg.merge_db,
            device: cfg.device,
            inode: cfg.inode,
            group: meta.gid(),
            original,
            successor,
            publication: cfg.publication,
        })
    }

    pub(super) fn is_provisioned(&self) -> bool {
        self.publication.is_some()
    }

    pub(super) fn sensor(&self) -> Option<&Sensor> {
        self.publication.as_ref()?.sensor.as_ref()
    }

    pub(super) fn original(&self) -> &Binding {
        &self.original
    }

    pub(super) fn initial_observation_target(
        &self,
        binding: &Binding,
    ) -> Result<Option<String>, Error> {
        if self.sensor().is_none() || binding.identity != self.original.identity {
            return Ok(None);
        }
        super::digest(&(
            "rustflow/orders-owner-target/v1",
            &self.merge_db,
            self.device,
            self.inode,
            &self.original.identity,
        ))
        .map(Some)
    }

    pub(super) fn check_publication(&self, profile: &str, report: &[u8]) -> Result<(), Error> {
        if self
            .publication
            .as_ref()
            .is_some_and(|pins| pins.profile == profile && pins.report == blob_digest(report))
        {
            Ok(())
        } else {
            Err(CONFIG)
        }
    }

    pub(super) fn check_target(&self, path: &Path, meta: &Metadata) -> Result<(), Error> {
        (self.merge_db == path
            && self.device == meta.dev()
            && self.inode == meta.ino()
            && self.group == meta.gid())
        .then_some(())
        .ok_or(CONFIG)
    }

    pub(super) fn anchor(&self, requested: &Binding) -> Result<&str, Error> {
        if requested.identity != self.original.identity
            && requested.identity != self.successor.identity
        {
            return Err(CONFIG);
        }
        Ok(&self.original.identity)
    }

    pub(super) fn predecessor(&self, requested: &Binding) -> Option<&Binding> {
        (requested.identity == self.successor.identity).then_some(&self.original)
    }
}
