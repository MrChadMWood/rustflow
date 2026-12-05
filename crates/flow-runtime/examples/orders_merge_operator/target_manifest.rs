//! Nondefault deployment-owner association. Neither service account can
//! issue one, and neither the existing singleton row nor receipts are edited.
use super::{Binding, BindingConfig, CONFIG, CONFIG_LIMIT};
use flow_model::Error;
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use serde::Deserialize;
use std::{
    fs::{self, Metadata, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const FORMAT: &str = "rustflow/private-orders-merge-pair/v1";
const LIMIT: u64 = 2 * CONFIG_LIMIT;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Provisioned {
    format: String,
    merge_db: PathBuf,
    device: u64,
    inode: u64,
    // The positions are the original and its one successor, not a group.
    bindings: [BindingConfig; 2],
}

pub(super) struct Association {
    merge_db: PathBuf,
    device: u64,
    inode: u64,
    group: u32,
    original: Binding,
    successor: Binding,
}

impl Association {
    pub(super) fn load(path: &Path, binding: &Binding) -> Result<Self, Error> {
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
        if cfg.format != FORMAT
            || original.deployment != successor.deployment
            || original.intent.scope() != successor.intent.scope()
            || original.writes != successor.writes
            || original.roles != successor.roles
            || original.id == successor.id
            || original.intent.inputs() == successor.intent.inputs()
            || original.intent.operation() == successor.intent.operation()
            || original.identity == successor.identity
            || ![&original.identity, &successor.identity].contains(&&binding.identity)
        {
            return Err(CONFIG);
        }
        Ok(Self {
            merge_db: cfg.merge_db,
            device: cfg.device,
            inode: cfg.inode,
            group: meta.gid(),
            original,
            successor,
        })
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
