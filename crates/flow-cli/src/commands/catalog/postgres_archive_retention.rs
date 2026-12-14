//! Exact predecessor witness for the static writer and its owner-side reader.
use flow_inspect::{catalog, header::read_bounded};
use flow_model::{
    Error,
    identity::blob_digest,
    native_history::{BatchManifest, MAX_MANIFEST_BYTES, ObjectPin, OutcomeBatch},
    native_task::{Deployment, valid_digest},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::native_task::MAX_CATALOG_BATCHES;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fs::{self, File, Metadata, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

pub(crate) const UNAVAILABLE: Error = Error("HISTORY_POSTGRES_RETENTION_UNAVAILABLE");
const MAX_ROOT_BYTES: usize = 64 * 1024;
const HEAD: &str = "catalog-v1.json";
const LINK: &str = "postgres_archive_retention";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Link {
    binding: String,
    run: String,
    previous: Option<ObjectPin>,
}

struct Root {
    value: Value,
    generation: String,
    pin: ObjectPin,
    link: Link,
}

pub(super) fn root_path(generation: &str) -> Option<String> {
    let nonce = generation.strip_prefix("native-")?;
    (nonce.len() == 32
        && nonce
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')))
    .then(|| format!("generations/{generation}/root.json"))
}

pub(super) fn open(path: &Path) -> Result<(File, Metadata), Error> {
    let uid = rustix::process::geteuid().as_raw();
    trusted_parents(path, uid).map_err(|_| UNAVAILABLE)?;
    let flags = rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(flags.bits() as i32)
        .open(path)
        .map_err(|_| UNAVAILABLE)?;
    let metadata = file.metadata().map_err(|_| UNAVAILABLE)?;
    if !metadata.is_file() || metadata.uid() != uid || metadata.mode() & 0o022 != 0 {
        return Err(UNAVAILABLE);
    }
    Ok((file, metadata))
}

fn decode(bytes: &[u8]) -> Result<Value, Error> {
    serde_json::from_slice(bytes).map_err(|_| UNAVAILABLE)
}

fn parse_root(bytes: &[u8], value: Value) -> Result<Root, Error> {
    let generation = value["generation"].as_str().ok_or(UNAVAILABLE)?.to_owned();
    let path = root_path(&generation).ok_or(UNAVAILABLE)?;
    let link: Link = serde_json::from_value(value[LINK].clone()).map_err(|_| UNAVAILABLE)?;
    if value["format"] != catalog::FORMAT
        || value["mode"] != "export"
        || value["coverage"]["archive"] != "partial"
        || !valid_digest(&link.binding)
    {
        return Err(UNAVAILABLE);
    }
    let pin = ObjectPin {
        path,
        sha256: blob_digest(bytes),
        size: bytes.len() as u64,
    };
    Ok(Root {
        value,
        generation,
        pin,
        link,
    })
}

fn head(destination: &Path) -> Result<Option<Root>, Error> {
    let path = destination.join(HEAD);
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(UNAVAILABLE),
        Ok(_) => (),
    }
    let (file, metadata) = open(&path)?;
    let bytes = read_bounded(file, MAX_ROOT_BYTES).map_err(|_| UNAVAILABLE)?;
    let value = decode(&bytes)?;
    if value.get(LINK).is_none() {
        return Ok(None);
    }
    let root = parse_root(&bytes, value)?;
    let (sealed, sealed_metadata) = open(&destination.join(&root.pin.path))?;
    if (metadata.dev(), metadata.ino()) != (sealed_metadata.dev(), sealed_metadata.ino())
        || read_bounded(sealed, MAX_ROOT_BYTES).map_err(|_| UNAVAILABLE)? != bytes
    {
        return Err(UNAVAILABLE);
    }
    Ok(Some(root))
}

/// Called while the publisher holds the destination lock, before staging the
/// immutable successor. The root rename publishes the link and the view together.
pub(super) fn link_previous(destination: &Path, successor: &Value) -> Result<Value, Error> {
    let mut successor = successor.clone();
    if let Some(previous) = head(destination)?
        && previous.value["native"]["workspace"] == successor["native"]["workspace"]
        && previous.value["native"]["incarnation"] == successor["native"]["incarnation"]
        && previous.value[LINK]["binding"] == successor[LINK]["binding"]
    {
        successor[LINK]["previous"] = json!(previous.pin);
    }
    Ok(successor)
}

pub(crate) struct Generation {
    root: ObjectPin,
    pub(crate) run: String,
    pub(crate) pins: Vec<(String, ObjectPin)>,
    pub(crate) packed_layout: Option<ObjectPin>,
    copies: Vec<ObjectPin>,
}

#[derive(Serialize)]
pub(crate) struct RequiredArchiveObject {
    kind: &'static str,
    pin: ObjectPin,
    required_by: Vec<ObjectPin>,
}

pub(crate) type RequiredArchiveObjects = BTreeMap<String, RequiredArchiveObject>;

fn record_required_object(
    objects: &mut RequiredArchiveObjects,
    kind: &'static str,
    pin: &ObjectPin,
    root: &ObjectPin,
) -> Result<(), Error> {
    match objects.entry(pin.path.clone()) {
        Entry::Vacant(entry) => {
            entry.insert(RequiredArchiveObject {
                kind,
                pin: pin.clone(),
                required_by: vec![root.clone()],
            });
        }
        Entry::Occupied(mut entry) => {
            let object = entry.get_mut();
            if object.pin != *pin || object.kind != kind {
                return Err(UNAVAILABLE);
            }
            if !object.required_by.contains(root) {
                object.required_by.push(root.clone());
            }
        }
    }
    Ok(())
}

impl Generation {
    fn read(
        destination: &Path,
        root: Root,
        deployment: &Deployment,
        binding: &str,
    ) -> Result<Self, Error> {
        if root.value["native"]["workspace"] != deployment.namespace
            || root.value["native"]["incarnation"] != deployment.incarnation
            || root.link.binding != binding
        {
            return Err(UNAVAILABLE);
        }
        let refs = root.value["archives"].as_array().ok_or(UNAVAILABLE)?;
        let packed_layout = root
            .value
            .get("packed_layout")
            .map(|pin| serde_json::from_value(pin.clone()).map_err(|_| UNAVAILABLE))
            .transpose()?;
        if !(1..=MAX_CATALOG_BATCHES).contains(&refs.len()) {
            return Err(UNAVAILABLE);
        }
        let mut pins = Vec::with_capacity(refs.len());
        let mut copies = Vec::with_capacity(refs.len());
        for reference in refs {
            let path = catalog::member_path(
                &root.generation,
                catalog::MemberKind::ArchiveManifest,
                reference,
            )
            .map_err(|_| UNAVAILABLE)?;
            let (file, _) = open(&destination.join(path))?;
            let bytes = read_bounded(file, MAX_MANIFEST_BYTES as usize).map_err(|_| UNAVAILABLE)?;
            let expected = catalog::member_reference(
                &root.generation,
                catalog::MemberKind::ArchiveManifest,
                &bytes,
            )
            .map_err(|_| UNAVAILABLE)?;
            let manifest: BatchManifest =
                serde_json::from_slice(&bytes).map_err(|_| UNAVAILABLE)?;
            if *reference != expected || !manifest.is_valid() {
                return Err(UNAVAILABLE);
            }
            let sha256 = blob_digest(&bytes);
            let size = bytes.len() as u64;
            copies.push(ObjectPin {
                path: path.into(),
                sha256: sha256.clone(),
                size,
            });
            let path = OutcomeBatch::manifest_path(&manifest.batch_id).ok_or(UNAVAILABLE)?;
            pins.push((manifest.batch_id, ObjectPin { path, sha256, size }));
        }
        Ok(Self {
            root: root.pin,
            run: root.link.run,
            pins,
            copies,
            packed_layout,
        })
    }

    pub(crate) fn report(
        &self,
        batches: &[OutcomeBatch],
        verify: impl Fn(&OutcomeBatch) -> Result<Vec<u8>, Error>,
        verify_pack: impl Fn(&ObjectPin, &[OutcomeBatch]) -> Result<ObjectPin, Error>,
        required: &mut RequiredArchiveObjects,
    ) -> Result<Value, Error> {
        if batches.len() != self.copies.len() {
            return Err(UNAVAILABLE);
        }
        let archives = batches
            .iter()
            .zip(&self.copies)
            .map(|(batch, copy)| {
                let bytes = verify(batch)?;
                let manifest = batch.manifest.as_ref().ok_or(UNAVAILABLE)?;
                let decoded = BatchManifest::decode_pinned(manifest, &bytes).ok_or(UNAVAILABLE)?;
                record_required_object(required, "manifest", manifest, &self.root)?;
                record_required_object(required, "parquet", &decoded.parquet, &self.root)?;
                Ok(json!({
                    "batch_id":batch.batch_id,
                    "catalog_copy":copy,
                    "archive":{"manifest":manifest,"parquet":decoded.parquet},
                }))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        let mut report = json!({"root":self.root,"run":self.run,"archives":archives});
        if let Some(layout) = &self.packed_layout {
            let parquet = verify_pack(layout, batches)?;
            record_required_object(required, "packed_layout", layout, &self.root)?;
            record_required_object(required, "packed_parquet", &parquet, &self.root)?;
            report["pack"] = json!({"layout":layout,"parquet":parquet});
        }
        Ok(report)
    }
}

/// Follow only pins from the serving head and its exact predecessor.
pub(crate) fn read_chain(
    destination: &Path,
    deployment: &Deployment,
    binding: &str,
    include_older: bool,
) -> Result<Vec<Generation>, Error> {
    let links = if include_older { 2 } else { 1 };
    let mut roots = vec![head(destination)?.ok_or(UNAVAILABLE)?];
    for _ in 0..links {
        let pin = roots
            .last()
            .unwrap()
            .link
            .previous
            .as_ref()
            .ok_or(UNAVAILABLE)?;
        let prior = read_predecessor(destination, pin)?;
        if roots.iter().any(|root| root.generation == prior.generation) {
            return Err(UNAVAILABLE);
        }
        roots.push(prior);
    }
    roots
        .into_iter()
        .map(|root| Generation::read(destination, root, deployment, binding))
        .collect()
}

fn read_predecessor(destination: &Path, previous: &ObjectPin) -> Result<Root, Error> {
    let relative = PathBuf::from(&previous.path);
    let generation = relative
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .ok_or(UNAVAILABLE)?;
    if root_path(generation).as_ref() != Some(&previous.path) {
        return Err(UNAVAILABLE);
    }
    let (file, _) = open(&destination.join(relative))?;
    let bytes = read_bounded(file, MAX_ROOT_BYTES).map_err(|_| UNAVAILABLE)?;
    let prior = parse_root(&bytes, decode(&bytes)?)?;
    if prior.pin != *previous {
        return Err(UNAVAILABLE);
    }
    Ok(prior)
}

pub(crate) fn verify_head(destination: &Path, selected: &Generation) -> Result<(), Error> {
    if !head(destination)?.is_some_and(|current| current.pin == selected.root) {
        return Err(UNAVAILABLE);
    }
    Ok(())
}
