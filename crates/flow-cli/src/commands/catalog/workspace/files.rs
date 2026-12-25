//! Sealed `rustflow.read/2` bodies of one generation, packed into bounded,
//! gzip-compressed, content-addressed packs (`packs/<sha256>.json.gz`).
//!
//! Bodies are appended to one open pack in writing order, so a resource and
//! the relation pages written just before it share a pack. A caller refers to
//! an earlier body by the marker `cursor(id)`; when a body is added the
//! marker becomes `{"body": n}` if the target is in the same pack, or the
//! absolute `{"pack", "size", "body"}` of its sealed pack. A forward
//! reference is refused. A chain is sized in a first pass (row lengths) and
//! sealed back to front, so each `next` names the following page. Every body
//! is bounded by `MAX_READ_FILE_BYTES` and every pack by
//! `MAX_READ_PACK_BYTES`; packs are written to the staged generation as they
//! fill and never retained.
use super::super::{IO, PUBLICATION_UNKNOWN, catalog, create_file, sync_dir};
use super::INVALID;
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use flow_inspect::catalog::{MAX_READ_FILE_BYTES, MAX_READ_PACK_BYTES};
use flow_model::{Error, identity};
use flow_store::native_task::history_scope::UnregisteredGuard;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};

/// Target bytes of one page; leaves headroom under the body bound for the
/// envelope, the last row and resolved cursors.
const PAGE_TARGET_BYTES: usize = 192 * 1024;
/// Serialized rows kept between the sizing and sealing passes of one chain;
/// a larger chain is re-serialized instead of held.
const ARENA_BYTES: usize = 32 << 20;
/// Uncompressed bytes after which an open pack is sealed: about 35-75 KB
/// stored, so an entity page (index leaf, its pack and a summary) stays
/// under the 300 KB page budget. Index leaves get their own packs.
pub(super) const PACK_TARGET_BYTES: usize = 512 * 1024;
/// Rows of one ID-index leaf, and leaves listed directly by the root before
/// a second index level is added.
const INDEX_LEAF_ROWS: usize = 1000;
const INDEX_ROOT_RANGES: usize = 64;
/// Fast deflate: packs are mostly repeated JSON keys and refs.
const GZIP_LEVEL: u32 = 3;
/// The marker prefix of a reference to an earlier body. Inside a JSON string
/// every `"` is escaped, so these bytes only occur as structure.
const MARKER: &[u8] = b"{\"$ref\":[";

/// A body: its pack's sequence number and its index in the pack.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BodyId {
    pack: u32,
    body: u32,
}

/// Marker for a reference to an earlier body, resolved when the referring
/// body is added.
pub(super) fn cursor(id: BodyId) -> Value {
    json!({"$ref":[id.pack, id.body]})
}

/// Where sealed packs go.
enum Out {
    #[cfg_attr(not(test), allow(dead_code, reason = "in-memory projection for tests"))]
    Memory(Vec<(String, Vec<u8>)>),
    Stage(ReadStage),
}

pub(super) struct Files {
    generation: String,
    out: Out,
    /// Uncompressed JSON of the open pack (header and bodies so far).
    open: Vec<u8>,
    open_seq: u32,
    open_bodies: u32,
    target: usize,
    /// (uncompressed SHA-256 hex, uncompressed size) per sealed pack.
    sealed: Vec<(String, u64)>,
    /// Packs written, their stored (compressed) bytes, bodies and the
    /// uncompressed bytes of all packs.
    pub(super) files: u64,
    pub(super) bytes: u64,
    pub(super) bodies: u64,
    pub(super) raw_bytes: u64,
}

/// One ID-index entry; the typed ref is rebuilt from the key when sealed.
pub(super) struct IndexRow {
    pub(super) key: String,
    pub(super) kind: &'static str,
    pub(super) body: BodyId,
}

impl IndexRow {
    /// The typed ref of an index key (see `index_key`).
    fn reference(&self) -> Value {
        match self.kind {
            "deployment" | "asset" => json!({"type":self.kind,"id":self.key}),
            _ => {
                let (id, deployment) = self.key.split_once('/').unwrap_or((&self.key, ""));
                json!({"type":self.kind,"id":id,"deployment":deployment})
            }
        }
    }
}

impl Files {
    fn new(generation: &str, out: Out) -> Self {
        let mut files = Self {
            generation: generation.into(),
            out,
            open: Vec::new(),
            open_seq: 0,
            open_bodies: 0,
            target: PACK_TARGET_BYTES,
            sealed: Vec::new(),
            files: 0,
            bytes: 0,
            bodies: 0,
            raw_bytes: 0,
        };
        files.start_pack();
        files
    }

    #[cfg(test)]
    pub(super) fn memory(generation: &str) -> Self {
        Self::new(generation, Out::Memory(Vec::new()))
    }

    pub(super) fn staged(generation: &str, stage: ReadStage) -> Self {
        Self::new(generation, Out::Stage(stage))
    }

    /// Seal the open pack and return the in-memory packs (tests).
    #[cfg(test)]
    pub(super) fn into_packs(mut self) -> Result<Vec<(String, Vec<u8>)>, Error> {
        self.boundary()?;
        match self.out {
            Out::Memory(packs) => Ok(packs),
            Out::Stage(_) => Err(INVALID),
        }
    }

    /// Seal the open pack and return the stage.
    pub(super) fn into_stage(mut self) -> Result<ReadStage, Error> {
        self.boundary()?;
        match self.out {
            Out::Stage(stage) => Ok(stage),
            Out::Memory(_) => Err(INVALID),
        }
    }

    fn start_pack(&mut self) {
        self.open.clear();
        self.open.extend_from_slice(b"{\"schema\":\"");
        self.open.extend_from_slice(catalog::READ_SCHEMA.as_bytes());
        self.open.extend_from_slice(b"\",\"generation\":\"");
        // Generations are `[a-z0-9-]`: no escaping.
        self.open.extend_from_slice(self.generation.as_bytes());
        self.open
            .extend_from_slice(b"\",\"kind\":\"pack\",\"bodies\":[");
        self.open_bodies = 0;
    }

    /// Uncompressed pack size after which `add` seals the open pack first.
    pub(super) fn set_pack_target(&mut self, bytes: usize) {
        self.target = bytes.min(MAX_READ_PACK_BYTES);
    }

    /// Seal the open pack, so later bodies start a new one (section
    /// boundaries keep unrelated readers out of one pack).
    pub(super) fn boundary(&mut self) -> Result<(), Error> {
        if self.open_bodies == 0 {
            return Ok(());
        }
        self.open.extend_from_slice(b"]}");
        if self.open.len() > MAX_READ_PACK_BYTES {
            return Err(INVALID);
        }
        let sha = identity::hex(&identity::sha256_bytes(&self.open));
        let size = self.open.len() as u64;
        let mut encoder = GzEncoder::new(
            Vec::with_capacity(self.open.len() / 4),
            Compression::new(GZIP_LEVEL),
        );
        encoder.write_all(&self.open).map_err(|_| INVALID)?;
        let stored = encoder.finish().map_err(|_| INVALID)?;
        self.files += 1;
        self.bytes += stored.len() as u64;
        self.raw_bytes += size;
        match &mut self.out {
            Out::Memory(packs) => packs.push((sha.clone(), self.open.clone())),
            Out::Stage(stage) => stage.put(&stored, &sha, size)?,
        }
        self.sealed.push((sha, size));
        self.open_seq += 1;
        self.start_pack();
        Ok(())
    }

    /// Replace every marker in `bytes` by the cursor of its body as seen
    /// from the open pack.
    fn resolve(&self, bytes: &[u8]) -> Result<Vec<u8>, Error> {
        let mut out = Vec::with_capacity(bytes.len() + 64);
        let mut at = 0;
        while let Some(found) = find(&bytes[at..], MARKER) {
            let start = at + found;
            out.extend_from_slice(&bytes[at..start]);
            let rest = &bytes[start + MARKER.len()..];
            let comma = rest.iter().position(|b| *b == b',').ok_or(INVALID)?;
            let close = rest.iter().position(|b| *b == b']').ok_or(INVALID)?;
            if close < comma || rest.get(close + 1) != Some(&b'}') {
                return Err(INVALID);
            }
            let number = |digits: &[u8]| -> Result<u32, Error> {
                std::str::from_utf8(digits)
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or(INVALID)
            };
            let pack = number(&rest[..comma])?;
            let body = number(&rest[comma + 1..close])?;
            if pack == self.open_seq {
                if body >= self.open_bodies {
                    return Err(INVALID);
                }
                write!(out, "{{\"body\":{body}}}").map_err(|_| INVALID)?;
            } else {
                let (sha, size) = self.sealed.get(pack as usize).ok_or(INVALID)?;
                write!(
                    out,
                    "{{\"pack\":\"{sha}\",\"size\":{size},\"body\":{body}}}"
                )
                .map_err(|_| INVALID)?;
            }
            at = start + MARKER.len() + close + 2;
        }
        out.extend_from_slice(&bytes[at..]);
        Ok(out)
    }

    /// Add one body `{"schema","generation",<members>}`; `members` is the
    /// serialized object content (without braces), with markers.
    fn add_raw(&mut self, members: &[u8]) -> Result<BodyId, Error> {
        let mut body = Vec::with_capacity(members.len() + 96);
        body.extend_from_slice(b"{\"schema\":\"");
        body.extend_from_slice(catalog::READ_SCHEMA.as_bytes());
        body.extend_from_slice(b"\",\"generation\":\"");
        body.extend_from_slice(self.generation.as_bytes());
        body.extend_from_slice(b"\",");
        body.extend_from_slice(members);
        body.push(b'}');
        let mut resolved = self.resolve(&body)?;
        if self.open_bodies > 0 && self.open.len() + resolved.len() + 3 > self.target {
            self.boundary()?;
            resolved = self.resolve(&body)?;
        }
        if resolved.len() > MAX_READ_FILE_BYTES {
            return Err(INVALID);
        }
        if self.open_bodies > 0 {
            self.open.push(b',');
        }
        self.open.extend_from_slice(&resolved);
        let id = BodyId {
            pack: self.open_seq,
            body: self.open_bodies,
        };
        self.open_bodies += 1;
        self.bodies += 1;
        Ok(id)
    }

    /// Add `{"kind": kind, ...fields}`.
    fn add_object(&mut self, kind: &str, fields: Map<String, Value>) -> Result<BodyId, Error> {
        let mut members = Vec::new();
        members.extend_from_slice(b"\"kind\":");
        serde_json::to_writer(&mut members, kind).map_err(|_| INVALID)?;
        for (key, value) in &fields {
            members.push(b',');
            serde_json::to_writer(&mut members, key).map_err(|_| INVALID)?;
            members.push(b':');
            serde_json::to_writer(&mut members, value).map_err(|_| INVALID)?;
        }
        self.add_raw(&members)
    }

    pub(super) fn resource(&mut self, data: &Value) -> Result<BodyId, Error> {
        let mut fields = Map::new();
        fields.insert("data".into(), data.clone());
        self.add_object("resource", fields)
    }

    /// A derived, unpaged body.
    pub(super) fn derived(
        &mut self,
        name: &str,
        derived_from: Value,
        data: Value,
        extra: &[(&str, Value)],
    ) -> Result<BodyId, Error> {
        let mut fields = Map::new();
        fields.insert("name".into(), json!(name));
        fields.insert("derived_from".into(), derived_from);
        for (key, value) in extra {
            fields.insert((*key).into(), value.clone());
        }
        fields.insert("data".into(), data);
        self.add_object("derived", fields)
    }

    /// Add a paged chain of `count` rows produced by `row(i)`, back to
    /// front, and return the first page. An empty listing is one empty page.
    /// `head` names the listing (`collection`, or `subject` and `relation`,
    /// or a derived `name` and `derived_from`).
    pub(super) fn chain(
        &mut self,
        kind: &str,
        head: &[(&str, Value)],
        count: usize,
        size: usize,
        row: impl FnMut(usize) -> Result<Value, Error>,
    ) -> Result<BodyId, Error> {
        let pages = self.chain_pages(kind, head, count, size, row)?;
        pages.first().map(|(_, id)| *id).ok_or(INVALID)
    }

    /// As `chain`, returning every page in order with the rows it holds.
    pub(super) fn chain_pages(
        &mut self,
        kind: &str,
        head: &[(&str, Value)],
        count: usize,
        size: usize,
        mut row: impl FnMut(usize) -> Result<Value, Error>,
    ) -> Result<Vec<(std::ops::Range<usize>, BodyId)>, Error> {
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
        // Pass 2: seal from the last page so each `next` names an earlier body.
        let mut next: Option<BodyId> = None;
        let mut sealed = Vec::with_capacity(chunks.len());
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
                "total":count,"next":next.map_or(Value::Null, cursor)});
            serde_json::to_writer(&mut members, &page).map_err(|_| INVALID)?;
            let id = self.add_raw(&members)?;
            sealed.push((range.clone(), id));
            next = Some(id);
        }
        sealed.reverse();
        Ok(sealed)
    }

    pub(super) fn page_rows(
        &mut self,
        head: &[(&str, Value)],
        rows: &[Value],
        size: usize,
    ) -> Result<BodyId, Error> {
        self.chain("page", head, rows.len(), size, |i| Ok(rows[i].clone()))
    }

    pub(super) fn relation(
        &mut self,
        subject: &Value,
        relation: &str,
        rows: &[Value],
    ) -> Result<BodyId, Error> {
        self.page_rows(
            &[("subject", subject.clone()), ("relation", json!(relation))],
            rows,
            super::RELATION_ROWS,
        )
    }

    /// Derived ID index of one collection: leaves of unique sorted keys and,
    /// when the leaves would not fit the root, one level of range bodies.
    /// Each leaf gets its own small pack so a point read stays small.
    /// Returns the root's range list `[{first, last, ref}]` (with markers).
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
        self.boundary()?;
        let target = self.target;
        self.set_pack_target(PAGE_TARGET_BYTES);
        let derived_from = json!({"collection":collection});
        let mut leaves = Vec::new();
        let mut at = 0;
        while at < rows.len() {
            let mut end = at;
            let mut bytes = 0;
            let mut data = Vec::new();
            while end < rows.len() && data.len() < INDEX_LEAF_ROWS {
                let r = &rows[end];
                let entry = json!({"key":r.key,"ref":r.reference(),"resource":cursor(r.body)});
                // Resolved cursors are longer than markers.
                let length = serde_json::to_vec(&entry).map_err(|_| INVALID)?.len() + 96;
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
            leaves.push(
                json!({"first":rows[at].key,"last":rows[end - 1].key,"ref":cursor(reference)}),
            );
            at = end;
        }
        let ranges = if leaves.len() <= INDEX_ROOT_RANGES {
            leaves
        } else {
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
                ranges.push(json!({"first":first,"last":last,"ref":cursor(reference)}));
            }
            ranges
        };
        self.boundary()?;
        self.set_pack_target(target);
        Ok(ranges)
    }

    /// Serialize `value` (the root) with every marker resolved to an
    /// absolute cursor. The open pack must be sealed first.
    pub(super) fn finish_value(&mut self, value: &Value) -> Result<Vec<u8>, Error> {
        self.boundary()?;
        let bytes = serde_json::to_vec(value).map_err(|_| INVALID)?;
        self.resolve(&bytes)
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    let first = needle[0];
    let mut at = 0;
    while at + needle.len() <= haystack.len() {
        let rel = haystack[at..].iter().position(|b| *b == first)?;
        let start = at + rel;
        if haystack.len() - start < needle.len() {
            return None;
        }
        if &haystack[start..start + needle.len()] == needle {
            return Some(start);
        }
        at = start + 1;
    }
    None
}

/// Decompress one stored pack (gzip) within the uncompressed bound.
pub(super) fn inflate(stored: &[u8]) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    GzDecoder::new(stored)
        .take(MAX_READ_PACK_BYTES as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|_| IO)?;
    if out.len() > MAX_READ_PACK_BYTES {
        return Err(IO);
    }
    Ok(out)
}

/// Set to a crash point's name, the exporter exits with status 86 at that
/// point (installed journeys prove crash ordering without kill timing):
/// `before-root-move` after the generation is staged, verified and synced
/// and before the head is renamed; `before-prune` after the head moved and
/// its directory was synced, before older generations are pruned.
pub(in super::super) const CRASH_ENV: &str = "RUSTFLOW_CATALOG_CRASH";

pub(in super::super) fn crash_point(point: &str) {
    if std::env::var_os(CRASH_ENV).is_some_and(|value| value == point) {
        std::process::exit(86);
    }
}

/// The generation directory name rule (`schemas/read/2`).
fn generation_name(name: &str) -> bool {
    (1..=48).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// A read-model destination held under its exclusive lock: the only writer
/// of its head and generations until dropped.
pub(in super::super) struct ReadHead {
    destination: PathBuf,
    guard: UnregisteredGuard,
}

impl ReadHead {
    /// The destination read without writing: what [`Self::current`] and
    /// [`Self::removable`] would find. It waits for a publication in
    /// progress (the destination's existing lock) and creates nothing.
    /// `None` when nothing was ever published there.
    pub(in super::super) fn inspect(destination: &Path) -> Result<Option<Self>, Error> {
        match fs::symlink_metadata(destination) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(IO),
            Ok(meta) if !meta.is_dir() => return Err(IO),
            Ok(_) => {}
        }
        match fs::symlink_metadata(destination.join("generations")) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(IO),
            Ok(meta) if !meta.is_dir() => return Err(IO),
            Ok(_) => {}
        }
        let destination = fs::canonicalize(destination).map_err(|_| IO)?;
        let guard = UnregisteredGuard::inspect(&destination).map_err(|_| IO)?;
        Ok(Some(Self { destination, guard }))
    }

    pub(in super::super) fn open(destination: &Path) -> Result<Self, Error> {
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
        Ok(Self { destination, guard })
    }

    fn generations(&self) -> PathBuf {
        self.destination.join("generations")
    }

    /// The sealed root of `generation`, if it is a complete read-model
    /// generation of that name.
    fn sealed(&self, generation: &str) -> Option<(Vec<u8>, Value)> {
        let dir = self.generations().join(generation);
        if !fs::symlink_metadata(&dir).is_ok_and(|m| m.is_dir()) {
            return None;
        }
        let bytes = fs::read(dir.join("root.json")).ok()?;
        if bytes.len() > MAX_READ_FILE_BYTES {
            return None;
        }
        let root: Value = serde_json::from_slice(&bytes).ok()?;
        (root["schema"] == catalog::READ_SCHEMA && root["generation"] == generation)
            .then_some((bytes, root))
    }

    /// The generation the head serves, when the head is a read-model root
    /// whose sealed generation is complete.
    pub(in super::super) fn current(&self) -> Option<String> {
        let bytes = fs::read(self.destination.join("catalog-v1.json")).ok()?;
        if bytes.len() > MAX_READ_FILE_BYTES {
            return None;
        }
        let root: Value = serde_json::from_slice(&bytes).ok()?;
        let generation = root["generation"]
            .as_str()
            .filter(|_| root["schema"] == catalog::READ_SCHEMA)?;
        let (sealed, _) = self.sealed(generation)?;
        (sealed == bytes).then(|| generation.to_owned())
    }

    /// Stage `generation`. A directory of that name that the head does not
    /// serve is a leftover (an export killed before its head moved, or a
    /// generation the head has since left): it is removed and restaged.
    pub(in super::super) fn stage(self, generation: &str) -> Result<ReadStage, Error> {
        if !generation_name(generation) || self.current().as_deref() == Some(generation) {
            return Err(IO);
        }
        let generation_dir = self.generations().join(generation);
        if fs::symlink_metadata(&generation_dir).is_ok() {
            remove_generation(&generation_dir)?;
            sync_dir(&self.generations())?;
        }
        fs::create_dir(&generation_dir).map_err(|_| IO)?;
        let pack_dir = generation_dir.join("packs");
        let stage = ReadStage {
            destination: self.destination.clone(),
            generation_dir,
            pack_dir,
            head: Some(self),
            written: Vec::new(),
            switched: false,
        };
        fs::create_dir(&stage.pack_dir).map_err(|_| IO)?;
        Ok(stage)
    }

    /// Remove every generation the head does not need, after the head
    /// moved: with `keep`, all but the head and its newest `keep - 1`
    /// predecessors (followed through `previous_generation`); always, every
    /// generation that was staged and never served. The head's generation is
    /// never removed. Returns the removed generations, in name order.
    pub(in super::super) fn prune(&self, keep: Option<u32>) -> Result<Vec<String>, Error> {
        let removed = self.removable(keep)?;
        for name in &removed {
            remove_generation(&self.generations().join(name))?;
        }
        if !removed.is_empty() {
            sync_dir(&self.generations())?;
        }
        self.guard.verify().map_err(|_| IO)?;
        Ok(removed)
    }

    /// The generations [`Self::prune`] would remove, in name order.
    pub(in super::super) fn removable(&self, keep: Option<u32>) -> Result<Vec<String>, Error> {
        if keep == Some(0) {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        let Some(head) = self.current() else {
            return Ok(Vec::new());
        };
        let mut kept = BTreeSet::new();
        let mut next = Some(head.clone());
        while let Some(generation) = next.take() {
            if keep.is_some_and(|keep| kept.len() >= keep as usize)
                || !generation_name(&generation)
                || kept.contains(&generation)
            {
                break;
            }
            let Some((_, root)) = self.sealed(&generation) else {
                break;
            };
            kept.insert(generation);
            next = root["data"]["previous_generation"]
                .as_str()
                .map(str::to_owned);
        }
        let mut removed = Vec::new();
        for entry in fs::read_dir(self.generations()).map_err(|_| IO)? {
            let entry = entry.map_err(|_| IO)?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if !generation_name(&name)
                || kept.contains(&name)
                || name == head
                || !entry.file_type().map_err(|_| IO)?.is_dir()
            {
                continue;
            }
            let dir = entry.path();
            // Without a count, only what was never served goes: a stage
            // whose head never moved still holds `root.tmp`, and a partial
            // stage or removal has no sealed root.
            let unserved = dir.join("root.tmp").exists() || self.sealed(&name).is_none();
            if keep.is_none() && !unserved {
                continue;
            }
            removed.push(name);
        }
        removed.sort();
        Ok(removed)
    }
}

/// Remove one generation directory, its sealed root first: an interrupted
/// removal leaves a directory that is no longer a complete generation, so
/// no head or prune ever keeps it.
fn remove_generation(dir: &Path) -> Result<(), Error> {
    for name in ["root.json", "root.tmp"] {
        match fs::remove_file(dir.join(name)) {
            Ok(()) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(_) => return Err(IO),
        }
    }
    sync_dir(dir)?;
    fs::remove_dir_all(dir).map_err(|_| IO)
}

/// A read-model generation staged in the destination while it is projected.
/// Dropped before `finish`, it removes its own unreferenced directory; the
/// served head is never touched.
pub(in super::super) struct ReadStage {
    destination: PathBuf,
    generation_dir: PathBuf,
    pack_dir: PathBuf,
    head: Option<ReadHead>,
    /// Uncompressed SHA-256 hex and size of every pack this stage wrote.
    written: Vec<(String, u64)>,
    switched: bool,
}

impl ReadStage {
    #[cfg(test)]
    pub(in super::super) fn open(destination: &Path, generation: &str) -> Result<Self, Error> {
        ReadHead::open(destination)?.stage(generation)
    }

    fn put(&mut self, stored: &[u8], sha: &str, size: u64) -> Result<(), Error> {
        let path = self.pack_dir.join(format!("{sha}.json.gz"));
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(mut file) => {
                file.write_all(stored).map_err(|_| IO)?;
                self.written.push((sha.to_owned(), size));
                Ok(())
            }
            // Identical content: already written by this stage.
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
            Err(_) => Err(IO),
        }
    }

    /// Verify every staged pack, sync the filesystem once, write the app
    /// files and sealed root, then switch the head by rename.
    pub(in super::super) fn finish(
        mut self,
        root: &[u8],
        app: &[(&str, &[u8])],
    ) -> Result<ReadHead, Error> {
        // Read each pack back and require the exact uncompressed bytes (size
        // and SHA-256) before the switch.
        for (sha, size) in &self.written {
            let path = self.pack_dir.join(format!("{sha}.json.gz"));
            let stored = flow_inspect::header::read_bounded(
                File::open(path).map_err(|_| IO)?,
                MAX_READ_PACK_BYTES + 4096,
            )
            .map_err(|_| IO)?;
            let bytes = inflate(&stored)?;
            if bytes.len() as u64 != *size || identity::hex(&identity::sha256_bytes(&bytes)) != *sha
            {
                return Err(IO);
            }
        }
        {
            let dir = File::open(&self.pack_dir).map_err(|_| IO)?;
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
        if root.len() > MAX_READ_FILE_BYTES {
            return Err(IO);
        }
        let sealed = self.generation_dir.join("root.json");
        create_file(&sealed, root)?;
        fs::hard_link(&sealed, self.generation_dir.join("root.tmp")).map_err(|_| IO)?;
        let generations = self.destination.join("generations");
        for path in [
            &self.pack_dir,
            &self.generation_dir,
            &generations,
            &self.destination,
        ] {
            sync_dir(path)?;
        }
        // Still locked while a refused stage removes itself on drop.
        self.head
            .as_ref()
            .ok_or(IO)?
            .guard
            .verify()
            .map_err(|_| IO)?;
        crash_point("before-root-move");
        // From here the new root may be served; never remove the generation.
        self.switched = true;
        fs::rename(
            self.generation_dir.join("root.tmp"),
            self.destination.join("catalog-v1.json"),
        )
        .map_err(|_| IO)?;
        sync_dir(&self.destination).map_err(|_| PUBLICATION_UNKNOWN)?;
        self.head.take().ok_or(IO)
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
