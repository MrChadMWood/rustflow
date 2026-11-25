//! Development LFAR/1 transport. Integrity is not authenticity or replay authority.
//! Member names are validated but never interpreted as filesystem destinations.
use flow_model::{Error, identity, json, profile::OperationalProfile, value::exact_fields};
use serde_json::{Value, json as object};
use std::{
    collections::BTreeSet,
    io::{Read, Write},
    time::{Duration, Instant},
};

const MAGIC: &[u8; 8] = b"LFAR1\r\n\x1a";
const END: &[u8; 8] = b"LFEND1\r\n";

/// Explicit opt-in, separate from the immutable source execution profile.
/// This is a development authorization, not a qualified supported profile.
#[derive(Clone, Copy, Debug)]
pub enum BudgetPolicy {
    SourceProfile,
    Development20261116,
}
impl BudgetPolicy {
    pub fn name(self) -> &'static str {
        match self {
            Self::SourceProfile => "source-profile",
            Self::Development20261116 => "development-20261116",
        }
    }
    fn caps(self, p: &OperationalProfile) -> Result<(usize, usize), Error> {
        match self {
            Self::SourceProfile => Ok((
                p.limit("archive_entry_bytes")?,
                p.limit("archive_total_bytes")?,
            )),
            Self::Development20261116 => Ok((1_048_576, 16_777_216)),
        }
    }
}

pub struct Member<'a> {
    pub path: String,
    pub digest: String,
    pub size: usize,
    pub reader: Box<dyn Read + 'a>,
}

fn safe_path(path: &str) -> bool {
    path.len() <= 256
        && !path.is_empty()
        && path
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"/._-".contains(&b))
        && path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && (path.starts_with("records/")
            || path.starts_with("objects/sha256/")
            || path.starts_with("source/"))
}

struct Meter {
    total: usize,
    maximum: usize,
    deadline: Instant,
    hash: identity::BlobHasher,
}
impl Meter {
    fn new(p: &OperationalProfile, maximum: usize) -> Result<Self, Error> {
        Ok(Self {
            total: 0,
            maximum,
            deadline: Instant::now()
                .checked_add(Duration::from_millis(
                    u64::try_from(
                        p.limit("reader_lifetime_ms")?
                            .min(p.limit("parser_cpu_ms")?),
                    )
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
                ))
                .ok_or(Error("RESOURCE_LIMIT"))?,
            hash: identity::BlobHasher::default(),
        })
    }
    fn admit(&mut self, count: usize) -> Result<(), Error> {
        if Instant::now() >= self.deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        let next = self
            .total
            .checked_add(count)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if next > self.maximum {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.total = next;
        Ok(())
    }
    fn read(&mut self, input: &mut impl Read, bytes: &mut [u8]) -> Result<(), Error> {
        self.admit(bytes.len())?;
        input
            .read_exact(bytes)
            .map_err(|_| Error("ARCHIVE_INCOMPLETE"))?;
        self.hash.update(bytes)
    }
    fn write(&mut self, output: &mut impl Write, bytes: &[u8]) -> Result<(), Error> {
        self.admit(bytes.len())?;
        output.write_all(bytes).map_err(|_| Error("ARCHIVE_IO"))?;
        self.hash.update(bytes)
    }
    fn length(&mut self, input: &mut impl Read) -> Result<usize, Error> {
        let mut bytes = [0; 8];
        self.read(input, &mut bytes)?;
        usize::try_from(u64::from_be_bytes(bytes)).map_err(|_| Error("RESOURCE_LIMIT"))
    }
}

fn digest_bytes(digest: &str) -> Result<[u8; 32], Error> {
    let text = digest
        .strip_prefix("sha256:")
        .ok_or(Error("INVALID_ARCHIVE"))?;
    if text.len() != 64 {
        return Err(Error("INVALID_ARCHIVE"));
    }
    let mut result = [0; 32];
    for (slot, pair) in result.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
        let hex = std::str::from_utf8(pair).map_err(|_| Error("INVALID_ARCHIVE"))?;
        *slot = u8::from_str_radix(hex, 16).map_err(|_| Error("INVALID_ARCHIVE"))?;
    }
    Ok(result)
}

fn charge_tree(value: &Value, remaining: &mut usize) -> Result<(), Error> {
    *remaining = remaining.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
    match value {
        Value::Array(values) => {
            for value in values {
                charge_tree(value, remaining)?;
            }
        }
        Value::Object(values) => {
            for value in values.values() {
                charge_tree(value, remaining)?;
            }
        }
        _ => (),
    }
    Ok(())
}

fn parse_shared(raw: &[u8], p: &OperationalProfile, remaining: &mut usize) -> Result<Value, Error> {
    if *remaining == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let value = json::parse(
        raw,
        flow_model::Limits {
            nodes: p.limits.nodes.min(*remaining),
            ..p.limits
        },
    )?;
    charge_tree(&value, remaining)?;
    Ok(value)
}

/// Writes no seal on a failed member write. Caller owns private destination staging.
pub fn write(
    output: impl Write,
    view: &Value,
    p: &OperationalProfile,
    policy: BudgetPolicy,
    members: &mut [Member<'_>],
) -> Result<usize, Error> {
    write_with_final_check(output, view, p, policy, members, || Ok(()))
}

/// Native exporters retain their original guard/lifetime through final sealing.
pub fn write_with_final_check(
    mut output: impl Write,
    view: &Value,
    p: &OperationalProfile,
    policy: BudgetPolicy,
    members: &mut [Member<'_>],
    final_check: impl FnOnce() -> Result<(), Error>,
) -> Result<usize, Error> {
    let (entry_cap, total_cap) = policy.caps(p)?;
    let mut meter = Meter::new(p, total_cap)?;
    if members.len() >= p.limit("archive_entries")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let view_bytes = identity::canonical(view, p.limits)?;
    if view_bytes.len() > p.query_bytes || view_bytes.len() > p.limit("parser_memory_bytes")? / 128
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut inventory = Vec::new();
    let view_digest = identity::blob_digest(&view_bytes);
    let all = std::iter::once(("records/view.json", view_bytes.len(), view_digest.as_str())).chain(
        members
            .iter()
            .map(|m| (m.path.as_str(), m.size, m.digest.as_str())),
    );
    let mut names = BTreeSet::new();
    let mut payload_bytes = 0usize;
    for (path, size, digest) in all {
        if !safe_path(path) || !names.insert(path) {
            return Err(Error("INVALID_ARCHIVE_PATH"));
        }
        digest_bytes(digest)?;
        if size > entry_cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
        payload_bytes = payload_bytes
            .checked_add(size)
            .and_then(|n| n.checked_add(8))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if payload_bytes > total_cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
        inventory.push(object!({"path":path,"size":size.to_string(),"digest":digest}));
    }
    drop(names);
    validate_view(
        view,
        &inventory,
        p,
        &mut p.limit("parser_work")?,
        meter.deadline,
    )?;
    let manifest = object!({"schema_version":1,"scope":"ordinary-workflow/1","budget_policy":policy.name(),
        "source_profile_id":p.profile_id,"members":inventory,
        "source_workspace_id":view["workspace"]["workspace_id"],"source_incarnation":view["workspace"]["incarnation"],
        "read_cut":view["workspace"]["read_cut"],"capabilities":view["capabilities"],
        "required_records":view["records"].as_object().ok_or(Error("INVALID_ARCHIVE"))?.keys().collect::<Vec<_>>(),
        "capture_policy":{"environment":"METADATA_ONLY","logs":"OMITTED","source":"EXPLICIT_INVENTORY","redaction":"NO_TRANSFORMATION"},
        "payload_inventory":view["payloads"]});
    let manifest = identity::canonical(&manifest, p.limits)?;
    let expected = 56usize
        .checked_add(manifest.len())
        .and_then(|n| n.checked_add(payload_bytes))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if expected > total_cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    meter.write(&mut output, MAGIC)?;
    meter.write(&mut output, &(manifest.len() as u64).to_be_bytes())?;
    meter.write(&mut output, &manifest)?;
    drop(manifest);
    meter.write(&mut output, &(view_bytes.len() as u64).to_be_bytes())?;
    meter.write(&mut output, &view_bytes)?;
    // Member streaming and the final check need neither serialized frame.
    drop(view_bytes);
    let mut buffer = [0; 65536];
    for member in members {
        meter.write(&mut output, &(member.size as u64).to_be_bytes())?;
        let mut left = member.size;
        let mut hash = identity::BlobHasher::default();
        while left > 0 {
            let count = left.min(buffer.len());
            member
                .reader
                .read_exact(&mut buffer[..count])
                .map_err(|_| Error("ARCHIVE_INCOMPLETE"))?;
            hash.update(&buffer[..count])?;
            meter.write(&mut output, &buffer[..count])?;
            left -= count;
        }
        if member
            .reader
            .read(&mut buffer[..1])
            .map_err(|_| Error("ARCHIVE_IO"))?
            != 0
            || hash.finish().0 != member.digest
        {
            return Err(Error("ARCHIVE_INTEGRITY"));
        }
    }
    final_check()?;
    meter.write(&mut output, END)?;
    meter.admit(32)?;
    let (hash, _) = meter.hash.finish();
    output
        .write_all(&digest_bytes(&hash)?)
        .map_err(|_| Error("ARCHIVE_IO"))?;
    output.flush().map_err(|_| Error("ARCHIVE_IO"))?;
    Ok(expected)
}

fn member_size(entry: &Value) -> Result<usize, Error> {
    let text = entry["size"].as_str().ok_or(Error("INVALID_ARCHIVE"))?;
    usize::try_from(crate::query::counter(text)?).map_err(|_| Error("RESOURCE_LIMIT"))
}

/// Streaming verification without extraction, source imports, or database access.
/// Only report metadata is retained. Blob/source members are hashed and discarded.
pub fn read(
    mut input: impl Read,
    p: &OperationalProfile,
    policy: BudgetPolicy,
) -> Result<Value, Error> {
    let (entry_cap, total_cap) = policy.caps(p)?;
    let mut remaining_work = p.limit("parser_work")?;
    let mut meter = Meter::new(p, total_cap)?;
    let mut magic = [0; 8];
    meter.read(&mut input, &mut magic)?;
    if &magic != MAGIC {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let length = meter.length(&mut input)?;
    if length > p.limits.bytes
        || length > total_cap.saturating_sub(56)
        || length > p.limit("parser_memory_bytes")? / 64
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut raw = vec![0; length];
    meter.read(&mut input, &mut raw)?;
    // Inspect the bounded canonical source without building an owned member
    // vector. Declared entry count is admitted before proportional JSON growth.
    let manifest_read = json::FieldRead::canonical(&raw, p.limits)?;
    let count = manifest_read
        .member("members")?
        .ok_or(Error("INVALID_ARCHIVE"))?
        .array_len()?
        .ok_or(Error("INVALID_ARCHIVE"))?;
    if count == 0 || count > p.limit("archive_entries")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for (name, maximum) in [
        ("required_records", p.query_rows),
        ("payload_inventory", p.limit("archive_entries")?),
    ] {
        if manifest_read
            .member(name)?
            .ok_or(Error("INVALID_ARCHIVE"))?
            .array_len()?
            .ok_or(Error("INVALID_ARCHIVE"))?
            > maximum
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    let manifest = parse_shared(&raw, p, &mut remaining_work)?;
    if !identity::canonical_matches(&manifest, &raw, p.limits)? {
        return Err(Error("INVALID_ARCHIVE"));
    }
    // Keep the validated owned manifest, not its serialized preimage, while
    // buffering and decoding the view member.
    drop(raw);
    let fields = manifest.as_object().ok_or(Error("INVALID_ARCHIVE"))?;
    exact_fields(
        fields,
        &[
            "schema_version",
            "scope",
            "budget_policy",
            "source_profile_id",
            "members",
            "source_workspace_id",
            "source_incarnation",
            "read_cut",
            "capabilities",
            "required_records",
            "capture_policy",
            "payload_inventory",
        ],
    )?;
    if manifest["schema_version"] != 1 || manifest["scope"] != "ordinary-workflow/1" {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    if manifest["source_profile_id"] != p.profile_id {
        return Err(Error("PROFILE_CONFLICT"));
    }
    if !matches!(
        manifest["budget_policy"].as_str(),
        Some("source-profile" | "development-20261116")
    ) {
        return Err(Error("INVALID_ARCHIVE"));
    }
    let entries = manifest["members"]
        .as_array()
        .ok_or(Error("INVALID_ARCHIVE"))?;
    if entries.is_empty() || entries.len() > p.limit("archive_entries")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut names = BTreeSet::new();
    let mut expected = 56usize.checked_add(length).ok_or(Error("RESOURCE_LIMIT"))?;
    for entry in entries {
        exact_fields(
            entry.as_object().ok_or(Error("INVALID_ARCHIVE"))?,
            &["path", "size", "digest"],
        )?;
        let path = entry["path"]
            .as_str()
            .ok_or(Error("INVALID_ARCHIVE_PATH"))?;
        if !safe_path(path) || !names.insert(path) {
            return Err(Error("INVALID_ARCHIVE_PATH"));
        }
        let size = member_size(entry)?;
        digest_bytes(entry["digest"].as_str().ok_or(Error("INVALID_ARCHIVE"))?)?;
        expected = expected
            .checked_add(8)
            .and_then(|n| n.checked_add(size))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if size > entry_cap || expected > total_cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    if entries[0]["path"] != "records/view.json" {
        return Err(Error("INVALID_ARCHIVE"));
    }
    drop(names);
    let mut view = None;
    let mut buffer = [0u8; 65536];
    for (index, entry) in entries.iter().enumerate() {
        let size = meter.length(&mut input)?;
        // Header validation has already required canonical decimal text. Compare
        // its numeric value without allocating a string or retaining a size table.
        if size != member_size(entry)? {
            return Err(Error("INVALID_ARCHIVE"));
        }
        let mut hash = identity::BlobHasher::default();
        let mut retained = Vec::new();
        if index == 0 {
            if size > p.limits.bytes
                || size > p.query_bytes
                || length.checked_add(size).ok_or(Error("RESOURCE_LIMIT"))?
                    > p.limit("parser_memory_bytes")? / 64
            {
                return Err(Error("RESOURCE_LIMIT"));
            }
            retained
                .try_reserve_exact(size)
                .map_err(|_| Error("RESOURCE_LIMIT"))?;
        }
        let mut left = size;
        while left > 0 {
            let count = left.min(buffer.len());
            meter.read(&mut input, &mut buffer[..count])?;
            hash.update(&buffer[..count])?;
            if index == 0 {
                retained.extend_from_slice(&buffer[..count]);
            }
            left -= count;
        }
        if entry["digest"] != hash.finish().0 {
            return Err(Error("ARCHIVE_INTEGRITY"));
        }
        if index == 0 {
            view = Some(parse_shared(&retained, p, &mut remaining_work)?);
        }
    }
    meter.read(&mut input, &mut magic)?;
    if &magic != END {
        return Err(Error("ARCHIVE_INCOMPLETE"));
    }
    meter.admit(32)?;
    let consumed = meter.total;
    let actual = digest_bytes(&meter.hash.finish().0)?;
    let mut seal = [0; 32];
    input
        .read_exact(&mut seal)
        .map_err(|_| Error("ARCHIVE_INCOMPLETE"))?;
    if actual != seal {
        return Err(Error("ARCHIVE_INTEGRITY"));
    }
    let mut trailing = [0];
    if input.read(&mut trailing).map_err(|_| Error("ARCHIVE_IO"))? != 0 {
        if consumed == total_cap {
            return Err(Error("RESOURCE_LIMIT"));
        }
        return Err(Error("INVALID_ARCHIVE"));
    }
    let view = view.ok_or(Error("INVALID_ARCHIVE"))?;
    let records = view["records"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE"))?;
    if manifest["source_workspace_id"] != view["workspace"]["workspace_id"]
        || manifest["source_incarnation"] != view["workspace"]["incarnation"]
        || manifest["read_cut"] != view["workspace"]["read_cut"]
        || manifest["capabilities"] != view["capabilities"]
        || manifest["payload_inventory"] != view["payloads"]
        || !manifest["required_records"].as_array().is_some_and(|ids| {
            ids.len() == records.len()
                && ids
                    .iter()
                    .zip(records.keys())
                    .all(|(id, key)| id.as_str() == Some(key))
        })
        || manifest["capture_policy"]
            != object!({"environment":"METADATA_ONLY","logs":"OMITTED","source":"EXPLICIT_INVENTORY","redaction":"NO_TRANSFORMATION"})
    {
        return Err(Error("ARCHIVE_INTEGRITY"));
    }
    validate_view(&view, entries, p, &mut remaining_work, meter.deadline)?;
    if Instant::now() >= meter.deadline {
        return Err(Error("ARTIFACT_DEADLINE"));
    }
    Ok(view)
}

fn validate_view(
    view: &Value,
    entries: &[Value],
    p: &OperationalProfile,
    remaining_work: &mut usize,
    deadline: Instant,
) -> Result<(), Error> {
    fn spend(left: &mut usize, deadline: Instant, amount: usize) -> Result<(), Error> {
        if Instant::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        *left = left.checked_sub(amount).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    fn comparison(value: &Value, left: &mut usize, deadline: Instant) -> Result<(), Error> {
        spend(left, deadline, 2)?; // This walk plus the subsequent immutable equality.
        match value {
            Value::String(text) => spend(left, deadline, text.len())?,
            Value::Array(items) => {
                for item in items {
                    comparison(item, left, deadline)?;
                }
            }
            Value::Object(items) => {
                for (key, item) in items {
                    spend(
                        left,
                        deadline,
                        key.len().checked_add(2).ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                    comparison(item, left, deadline)?;
                }
            }
            _ => (),
        }
        Ok(())
    }
    charge_tree(view, remaining_work)?;
    exact_fields(
        view.as_object().ok_or(Error("INVALID_ARCHIVE"))?,
        &[
            "schema_version",
            "scope",
            "workspace",
            "workflow_id",
            "initial",
            "tasks",
            "terminal",
            "records",
            "payloads",
            "capabilities",
            "capability_reasons",
            "integrity",
        ],
    )?;
    if view["schema_version"] != 1 || view["scope"] != "ordinary-workflow/1" {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    if view["workspace"]["profile_id"] != p.profile_id
        || view["initial"]["profile_id"] != p.profile_id
    {
        return Err(Error("PROFILE_CONFLICT"));
    }
    if view["initial"]["command"]["command_id"] != view["workflow_id"] {
        return Err(Error("INVALID_ARCHIVE"));
    }
    flow_model::archive::validate_portable(view, p, &mut |amount| {
        if Instant::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        *remaining_work = remaining_work
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    })?;
    let capabilities = flow_model::archive::capabilities_with_meter(view, &mut |amount| {
        spend(remaining_work, deadline, amount)
    })?;
    if view["capabilities"] != capabilities || view["integrity"] != "CHECKSUM_NOT_AUTHENTICITY" {
        return Err(Error("INVALID_ARCHIVE_CAPABILITIES"));
    }
    let cut = crate::query::counter(
        view["workspace"]["read_cut"]
            .as_str()
            .ok_or(Error("INVALID_ARCHIVE"))?,
    )?;
    for receipt in std::iter::once(&view["initial"])
        .chain(
            view["tasks"]
                .as_object()
                .ok_or(Error("INVALID_ARCHIVE"))?
                .values(),
        )
        .chain((!view["terminal"].is_null()).then_some(&view["terminal"]))
    {
        let sequence = crate::query::counter(
            receipt["committed_sequence"]
                .as_str()
                .ok_or(Error("INVALID_ARCHIVE"))?,
        )?;
        if sequence == 0 || sequence > cut {
            return Err(Error("INVALID_ARCHIVE_CUT"));
        }
    }
    let records = view["records"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE"))?;
    if records.len() > p.query_rows {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // The same immutable records have just passed portable closed grammar,
    // identity and domain validation under the shared invocation meter.
    fn embedded(
        value: &Value,
        records: &serde_json::Map<String, Value>,
        left: &mut usize,
        deadline: Instant,
    ) -> Result<(), Error> {
        spend(left, deadline, 1)?;
        match value {
            Value::Object(map) => {
                // Tagged application values are DATA, not record envelopes.
                if map.contains_key("tag") {
                    return Ok(());
                }
                if let Some(id) = map.get("record_id").and_then(Value::as_str) {
                    spend(
                        left,
                        deadline,
                        (id.len() + 1)
                            .checked_mul(records.len() + 1)
                            .ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                    if map.contains_key("record_type") {
                        comparison(value, left, deadline)?;
                    }
                    if map.contains_key("record_type") && records.get(id) != Some(value) {
                        return Err(Error("ARCHIVE_INTEGRITY"));
                    }
                }
                for value in map.values() {
                    embedded(value, records, left, deadline)?;
                }
            }
            Value::Array(values) => {
                for value in values {
                    embedded(value, records, left, deadline)?;
                }
            }
            _ => (),
        }
        Ok(())
    }
    for key in ["initial", "tasks", "terminal"] {
        embedded(&view[key], records, remaining_work, deadline)?;
    }
    let profile = records
        .get(&p.profile_id)
        .ok_or(Error("ARCHIVE_REFERENCE_UNAVAILABLE"))?;
    if profile["payload"] != p.payload {
        return Err(Error("PROFILE_CONFLICT"));
    }
    fn references(
        value: &Value,
        records: &serde_json::Map<String, Value>,
        left: &mut usize,
        deadline: Instant,
    ) -> Result<(), Error> {
        spend(left, deadline, 1)?;
        match value {
            Value::String(text) => {
                spend(left, deadline, text.len())?;
                if let Some((domain, tail)) = text.split_once(':')
                    && identity::CONTENT_DOMAINS.contains(&domain)
                    && domain != "message"
                    && (tail.starts_with("sha256:")
                        || (matches!(domain, "run" | "attempt" | "segment" | "acceptance")
                            && tail.starts_with("r128:")))
                    && !records.contains_key(text)
                {
                    return Err(Error("ARCHIVE_REFERENCE_UNAVAILABLE"));
                }
            }
            Value::Array(values) => {
                for value in values {
                    references(value, records, left, deadline)?;
                }
            }
            Value::Object(values) => {
                if values.contains_key("tag") {
                    return Ok(());
                }
                for (key, value) in values {
                    if key != "interpreter_identity" {
                        references(value, records, left, deadline)?;
                    }
                }
            }
            _ => (),
        }
        Ok(())
    }
    for key in ["initial", "tasks", "terminal", "records"] {
        references(&view[key], records, remaining_work, deadline)?;
    }
    let payloads = view["payloads"]
        .as_array()
        .ok_or(Error("INVALID_ARCHIVE"))?;
    if payloads.len() > p.limit("archive_entries")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut names = BTreeSet::new();
    let mut expected_payloads = std::collections::BTreeMap::new();
    for record in records.values() {
        spend(remaining_work, deadline, 1)?;
        let source = record["record_type"] == "source_snapshot";
        if source || (record["record_type"] == "result" && record["payload"]["codec"] == "file") {
            let body = &record["payload"];
            let digest = body[if source { "source_blob" } else { "blob_digest" }]
                .as_str()
                .ok_or(Error("ARCHIVE_REFERENCE_UNAVAILABLE"))?;
            digest_bytes(digest)?;
            let hash = digest
                .strip_prefix("sha256:")
                .ok_or(Error("INVALID_ARCHIVE"))?;
            let path = if source {
                format!("source/{hash}")
            } else {
                format!("objects/sha256/{hash}")
            };
            spend(
                remaining_work,
                deadline,
                256usize
                    .checked_mul(expected_payloads.len() + 1)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            expected_payloads.insert(
                path,
                (
                    digest,
                    &body["byte_count"],
                    if source { "source" } else { "output" },
                ),
            );
        }
    }
    let mut included = 0;
    for payload in payloads {
        spend(remaining_work, deadline, 32)?;
        exact_fields(
            payload.as_object().ok_or(Error("INVALID_ARCHIVE"))?,
            &["path", "digest", "size", "included", "role", "reason"],
        )?;
        let path = payload["path"].as_str().ok_or(Error("INVALID_ARCHIVE"))?;
        if !safe_path(path) || !names.insert(path) {
            return Err(Error("INVALID_ARCHIVE_PATH"));
        }
        let include = payload["included"]
            .as_bool()
            .ok_or(Error("INVALID_ARCHIVE"))?;
        let (digest, size, role) = expected_payloads
            .remove(path)
            .ok_or(Error("INVALID_ARCHIVE"))?;
        if payload["digest"] != digest
            || &payload["size"] != size
            || payload["role"] != role
            || payload["reason"]
                != if include {
                    "SELECTED"
                } else {
                    "CAPTURE_POLICY_OMITTED"
                }
        {
            return Err(Error("ARCHIVE_INTEGRITY"));
        }
        let entry = entries.iter().find(|entry| entry["path"] == path);
        if include {
            included += 1;
            let entry = entry.ok_or(Error("ARCHIVE_REFERENCE_UNAVAILABLE"))?;
            if entry["digest"] != payload["digest"] || entry["size"] != payload["size"] {
                return Err(Error("ARCHIVE_INTEGRITY"));
            }
        } else if entry.is_some() {
            return Err(Error("INVALID_ARCHIVE"));
        }
    }
    if included + 1 != entries.len() || !expected_payloads.is_empty() {
        return Err(Error("INVALID_ARCHIVE"));
    }
    Ok(())
}
