//! Sealed `rustflow.read/1` files of one generation: paged chains sealed
//! back to front, two-level derived ID indexes, and streaming staging.
//!
//! Every file is encoded once, content-addressed and bounded by
//! `MAX_READ_FILE_BYTES`. A chain is sized in a first pass (row lengths) and
//! sealed in a second, so a page never exceeds the bound and its `next` is
//! always the exact reference of the following page. Large exports stream
//! straight into the staged generation directory; the root is switched only
//! after every file is verified and the filesystem is synced.
use super::super::{IO, PUBLICATION_UNKNOWN, Pages, catalog, create_file, sync_dir};
use super::INVALID;
use flow_inspect::catalog::{MAX_READ_FILE_BYTES, MemberKind, PageKind};
use flow_model::{Error, identity};
use flow_store::native_task::history_scope::UnregisteredGuard;
use serde_json::{Map, Value, json};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};

/// Target bytes of one page; leaves headroom under the per-file bound for
/// the envelope and the last row.
const PAGE_TARGET_BYTES: usize = 192 * 1024;
/// Serialized rows kept between the sizing and sealing passes of one chain;
/// a larger chain is re-serialized instead of held.
const ARENA_BYTES: usize = 32 << 20;
/// Rows of one ID-index leaf, and leaves listed directly by the root before
/// a second index level is added.
const INDEX_LEAF_ROWS: usize = 1000;
const INDEX_ROOT_RANGES: usize = 64;

/// Where sealed files go.
enum Out {
    #[cfg_attr(not(test), allow(dead_code, reason = "in-memory projection for tests"))]
    Memory(Pages),
    Stage(ReadStage),
}

pub(super) struct Files {
    generation: String,
    out: Out,
    pub(super) files: u64,
    pub(super) bytes: u64,
}

/// One ID-index entry; the typed ref is rebuilt from the key when sealed.
pub(super) struct IndexRow {
    pub(super) key: String,
    pub(super) reference: Value,
    pub(super) resource: Value,
}

impl Files {
    #[cfg(test)]
    pub(super) fn memory(generation: &str) -> Self {
        Self {
            generation: generation.into(),
            out: Out::Memory(Vec::new()),
            files: 0,
            bytes: 0,
        }
    }

    pub(super) fn staged(generation: &str, stage: ReadStage) -> Self {
        Self {
            generation: generation.into(),
            out: Out::Stage(stage),
            files: 0,
            bytes: 0,
        }
    }

    #[cfg(test)]
    pub(super) fn into_projection(self, root: Value) -> Result<super::Projection, Error> {
        match self.out {
            Out::Memory(pages) => Ok(super::Projection {
                pages,
                manifests: Vec::new(),
                root,
            }),
            Out::Stage(_) => Err(INVALID),
        }
    }

    pub(super) fn into_stage(self) -> Result<ReadStage, Error> {
        match self.out {
            Out::Stage(stage) => Ok(stage),
            Out::Memory(_) => Err(INVALID),
        }
    }

    /// Seal one file: `{"schema","generation",<members>}` where `members`
    /// is the serialized object body (without braces) of the envelope.
    fn seal_raw(&mut self, members: &[u8]) -> Result<Value, Error> {
        let mut bytes = Vec::with_capacity(members.len() + 96);
        bytes.extend_from_slice(b"{\"schema\":\"");
        bytes.extend_from_slice(catalog::READ_SCHEMA.as_bytes());
        bytes.extend_from_slice(b"\",\"generation\":");
        serde_json::to_writer(&mut bytes, &self.generation).map_err(|_| INVALID)?;
        bytes.push(b',');
        bytes.extend_from_slice(members);
        bytes.push(b'}');
        if bytes.len() > MAX_READ_FILE_BYTES {
            return Err(INVALID);
        }
        let reference = catalog::member_reference(&self.generation, MemberKind::ReadFile, &bytes)?;
        let length = bytes.len() as u64;
        // Content addressing deduplicates identical files.
        let new = match &mut self.out {
            Out::Memory(pages) => {
                let new = !pages.iter().any(|(_, _, r)| r == &reference);
                if new {
                    pages.push((PageKind::Read, bytes, reference.clone()));
                }
                new
            }
            Out::Stage(stage) => stage.put(&bytes, &reference)?,
        };
        if new {
            self.files += 1;
            self.bytes += length;
        }
        Ok(reference)
    }

    /// Seal `{"kind": kind, ...fields}`.
    fn seal_object(&mut self, kind: &str, fields: Map<String, Value>) -> Result<Value, Error> {
        let mut members = Vec::new();
        members.extend_from_slice(b"\"kind\":");
        serde_json::to_writer(&mut members, kind).map_err(|_| INVALID)?;
        for (key, value) in &fields {
            members.push(b',');
            serde_json::to_writer(&mut members, key).map_err(|_| INVALID)?;
            members.push(b':');
            serde_json::to_writer(&mut members, value).map_err(|_| INVALID)?;
        }
        self.seal_raw(&members)
    }

    pub(super) fn resource(&mut self, data: &Value) -> Result<Value, Error> {
        let mut fields = Map::new();
        fields.insert("data".into(), data.clone());
        self.seal_object("resource", fields)
    }

    /// A derived, unpaged file.
    pub(super) fn derived(
        &mut self,
        name: &str,
        derived_from: Value,
        data: Value,
        extra: &[(&str, Value)],
    ) -> Result<Value, Error> {
        let mut fields = Map::new();
        fields.insert("name".into(), json!(name));
        fields.insert("derived_from".into(), derived_from);
        for (key, value) in extra {
            fields.insert((*key).into(), value.clone());
        }
        fields.insert("data".into(), data);
        self.seal_object("derived", fields)
    }

    /// Seal a paged chain of `count` rows produced by `row(i)`, back to
    /// front, and return the first page's reference. An empty listing is one
    /// empty page. `head` names the listing (`collection`, or `subject` and
    /// `relation`, or a derived `name` and `derived_from`).
    pub(super) fn chain(
        &mut self,
        kind: &str,
        head: &[(&str, Value)],
        count: usize,
        size: usize,
        mut row: impl FnMut(usize) -> Result<Value, Error>,
    ) -> Result<Value, Error> {
        // Pass 1: row sizes (and, while small, the rows themselves).
        let mut lengths = Vec::with_capacity(count);
        let mut arena: Option<Vec<u8>> = Some(Vec::new());
        let mut scratch = Vec::new();
        for i in 0..count {
            scratch.clear();
            serde_json::to_writer(&mut scratch, &row(i)?).map_err(|_| INVALID)?;
            if scratch.len() > PAGE_TARGET_BYTES {
                return Err(INVALID);
            }
            lengths.push(scratch.len());
            if let Some(buffer) = &mut arena {
                if buffer.len() + scratch.len() > ARENA_BYTES {
                    arena = None;
                } else {
                    buffer.extend_from_slice(&scratch);
                }
            }
        }
        let mut offsets = Vec::with_capacity(count + 1);
        offsets.push(0usize);
        for length in &lengths {
            offsets.push(offsets.last().copied().unwrap_or(0) + length);
        }
        let mut chunks = Vec::new();
        let (mut start, mut bytes) = (0, 0);
        for (i, length) in lengths.iter().enumerate() {
            if i > start && (i - start >= size || bytes + length + 1 > PAGE_TARGET_BYTES) {
                chunks.push(start..i);
                start = i;
                bytes = 0;
            }
            bytes += length + 1;
        }
        if count > start || chunks.is_empty() {
            chunks.push(start..count);
        }
        let mut head_bytes = Vec::new();
        head_bytes.extend_from_slice(b"\"kind\":");
        serde_json::to_writer(&mut head_bytes, kind).map_err(|_| INVALID)?;
        for (key, value) in head {
            head_bytes.push(b',');
            serde_json::to_writer(&mut head_bytes, key).map_err(|_| INVALID)?;
            head_bytes.push(b':');
            serde_json::to_writer(&mut head_bytes, value).map_err(|_| INVALID)?;
        }
        // Pass 2: seal from the last page so each `next` is an exact reference.
        let mut next = Value::Null;
        for (number, range) in chunks.iter().enumerate().rev() {
            let mut members = head_bytes.clone();
            members.extend_from_slice(b",\"data\":[");
            for i in range.clone() {
                if i > range.start {
                    members.push(b',');
                }
                match &arena {
                    Some(buffer) => members.extend_from_slice(&buffer[offsets[i]..offsets[i + 1]]),
                    None => {
                        serde_json::to_writer(&mut members, &row(i)?).map_err(|_| INVALID)?;
                    }
                }
            }
            members.extend_from_slice(b"],\"page\":");
            let page = json!({"number":number + 1,"size":size,"count":range.len(),
                "total":count,"next":next});
            serde_json::to_writer(&mut members, &page).map_err(|_| INVALID)?;
            next = self.seal_raw(&members)?;
        }
        Ok(next)
    }

    pub(super) fn page_rows(
        &mut self,
        head: &[(&str, Value)],
        rows: &[Value],
        size: usize,
    ) -> Result<Value, Error> {
        self.chain("page", head, rows.len(), size, |i| Ok(rows[i].clone()))
    }

    pub(super) fn relation(
        &mut self,
        subject: &Value,
        relation: &str,
        rows: &[Value],
    ) -> Result<Value, Error> {
        self.page_rows(
            &[("subject", subject.clone()), ("relation", json!(relation))],
            rows,
            super::RELATION_ROWS,
        )
    }

    /// Derived ID index of one collection: leaves of unique sorted keys and,
    /// when the leaves would not fit the root, one level of range files.
    /// Returns the root's range list `[{first, last, ref}]`.
    pub(super) fn id_index(
        &mut self,
        collection: &str,
        mut rows: Vec<IndexRow>,
    ) -> Result<Vec<Value>, Error> {
        rows.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        // Keys are unique: a repeated key is a projection error, never piled
        // into one unbounded shard.
        if rows.windows(2).any(|w| w[0].key == w[1].key) {
            return Err(INVALID);
        }
        let derived_from = json!({"collection":collection});
        let mut leaves = Vec::new();
        let mut at = 0;
        while at < rows.len() {
            let mut end = at;
            let mut bytes = 0;
            let mut data = Vec::new();
            while end < rows.len() && data.len() < INDEX_LEAF_ROWS {
                let r = &rows[end];
                let entry = json!({"key":r.key,"ref":r.reference,"resource":r.resource});
                let length = serde_json::to_vec(&entry).map_err(|_| INVALID)?.len();
                if !data.is_empty() && bytes + length > PAGE_TARGET_BYTES {
                    break;
                }
                bytes += length + 1;
                data.push(entry);
                end += 1;
            }
            let reference = self.derived(
                "id_index",
                derived_from.clone(),
                Value::Array(data),
                &[("collection", json!(collection))],
            )?;
            leaves.push(json!({"first":rows[at].key,"last":rows[end - 1].key,"ref":reference}));
            at = end;
        }
        if leaves.len() <= INDEX_ROOT_RANGES {
            return Ok(leaves);
        }
        let mut ranges = Vec::new();
        for group in leaves.chunks(INDEX_LEAF_ROWS) {
            let first = group[0]["first"].clone();
            let last = group[group.len() - 1]["last"].clone();
            let reference = self.derived(
                "id_index_ranges",
                derived_from.clone(),
                Value::Array(group.to_vec()),
                &[("collection", json!(collection))],
            )?;
            ranges.push(json!({"first":first,"last":last,"ref":reference}));
        }
        Ok(ranges)
    }
}

/// A read-model generation staged in the destination while it is projected.
/// Dropped before `finish`, it removes its own unreferenced directory; the
/// served head is never touched.
pub(in super::super) struct ReadStage {
    destination: PathBuf,
    generation_dir: PathBuf,
    page_dir: PathBuf,
    guard: UnregisteredGuard,
    /// SHA-256 and size of every file this stage wrote.
    written: Vec<([u8; 32], u64)>,
    switched: bool,
}

impl ReadStage {
    pub(in super::super) fn open(destination: &Path, generation: &str) -> Result<Self, Error> {
        if !fs::symlink_metadata(destination).map_err(|_| IO)?.is_dir() {
            return Err(IO);
        }
        let destination = fs::canonicalize(destination).map_err(|_| IO)?;
        let guard = UnregisteredGuard::acquire(&destination).map_err(|_| IO)?;
        let dir = destination.join("generations");
        match fs::create_dir(&dir) {
            Ok(()) => (),
            Err(error)
                if error.kind() == std::io::ErrorKind::AlreadyExists
                    && fs::symlink_metadata(&dir).map_err(|_| IO)?.is_dir() => {}
            Err(_) => return Err(IO),
        }
        let generation_dir = dir.join(generation);
        fs::create_dir(&generation_dir).map_err(|_| IO)?;
        let page_dir = generation_dir.join("pages");
        let stage = Self {
            destination,
            generation_dir,
            page_dir,
            guard,
            written: Vec::new(),
            switched: false,
        };
        fs::create_dir(&stage.page_dir).map_err(|_| IO)?;
        Ok(stage)
    }

    fn put(&mut self, bytes: &[u8], reference: &Value) -> Result<bool, Error> {
        let name = format!("{}.json", reference["sha256"].as_str().ok_or(INVALID)?);
        let path = self.page_dir.join(name);
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut file) => {
                use std::io::Write;
                file.write_all(bytes).map_err(|_| IO)?;
                self.written
                    .push((identity::sha256_bytes(bytes), bytes.len() as u64));
                Ok(true)
            }
            // Identical content: already written by this stage.
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(_) => Err(IO),
        }
    }

    /// Verify every staged file, sync the filesystem once, write the app
    /// files and sealed root, then switch the head by rename.
    pub(in super::super) fn finish(
        mut self,
        root: &Value,
        app: &[(&str, &[u8])],
    ) -> Result<(), Error> {
        // Every file was encoded and bounded when sealed; read each back and
        // require the exact bytes (size and SHA-256) before the switch.
        for (digest, size) in &self.written {
            let path = self
                .page_dir
                .join(format!("{}.json", identity::hex(digest)));
            let bytes = flow_inspect::header::read_bounded(
                File::open(path).map_err(|_| IO)?,
                MAX_READ_FILE_BYTES,
            )
            .map_err(|_| IO)?;
            if bytes.len() as u64 != *size || identity::sha256_bytes(&bytes) != *digest {
                return Err(IO);
            }
        }
        {
            let dir = File::open(&self.page_dir).map_err(|_| IO)?;
            rustix::fs::syncfs(&dir).map_err(|_| IO)?;
        }
        for (name, bytes) in app {
            let path = self.destination.join(name);
            if path.exists() {
                // Do not replace the deployed reader in an existing view.
                let metadata = fs::symlink_metadata(&path).map_err(|_| IO)?;
                if !metadata.is_file()
                    || metadata.len() != bytes.len() as u64
                    || fs::read(path).map_err(|_| IO)? != *bytes
                {
                    return Err(IO);
                }
            } else {
                create_file(&path, bytes)?;
            }
        }
        let bytes = serde_json::to_vec(root).map_err(|_| IO)?;
        let sealed = self.generation_dir.join("root.json");
        create_file(&sealed, &bytes)?;
        fs::hard_link(&sealed, self.generation_dir.join("root.tmp")).map_err(|_| IO)?;
        let generations = self.destination.join("generations");
        for path in [
            &self.page_dir,
            &self.generation_dir,
            &generations,
            &self.destination,
        ] {
            sync_dir(path)?;
        }
        self.guard.verify().map_err(|_| IO)?;
        // From here the new root may be served; never remove the generation.
        self.switched = true;
        fs::rename(
            self.generation_dir.join("root.tmp"),
            self.destination.join("catalog-v1.json"),
        )
        .map_err(|_| IO)?;
        sync_dir(&self.destination).map_err(|_| PUBLICATION_UNKNOWN)
    }
}

impl Drop for ReadStage {
    fn drop(&mut self) {
        if !self.switched {
            // Unreferenced by any root: remove the partial generation.
            let _ = fs::remove_dir_all(&self.generation_dir);
        }
    }
}
