//! Required successor semantics for managed blob availability and operator pins.
//! Immutable facts are authority; the versioned index is checked independently.
use super::*;
use serde::{Deserialize, Serialize};
use std::os::unix::fs::MetadataExt;

pub(super) const BLOB: &str = "RETENTION_BLOB_STATE";
pub(super) const PIN: &str = "RETENTION_PIN_STATE";
const PROJECTION: &str = "retention-v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BlobAvailability {
    AvailableVerified,
    Deleting,
    Erased,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FileIdentity {
    pub device: u64,
    pub inode: u64,
    pub bytes: u64,
    pub mtime: i64,
    pub mtime_nsec: i64,
    pub ctime: i64,
    pub ctime_nsec: i64,
}
impl FileIdentity {
    pub fn observe(file: &File) -> Result<Self, Error> {
        let m = file.metadata().map_err(|_| Error("ARTIFACT_IO"))?;
        if !m.is_file()
            || m.nlink() != 1
            || m.uid() != rustix::process::geteuid().as_raw()
            || m.mode() & 0o777 != 0o600
        {
            return Err(Error("UNSAFE_ARTIFACT"));
        }
        Ok(Self {
            device: m.dev(),
            inode: m.ino(),
            bytes: m.len(),
            mtime: m.mtime(),
            mtime_nsec: m.mtime_nsec(),
            ctime: m.ctime(),
            ctime_nsec: m.ctime_nsec(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BlobState {
    pub digest: String,
    pub availability: BlobAvailability,
    pub file: FileIdentity,
    pub launch_id: String,
    pub deletion: Option<String>,
}

pub(super) fn enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    let workspace: String = c
        .query_row(
            "SELECT workspace_id FROM workspace_header WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let genesis = file_outputs::read_fact(c, p, 1, "WORKSPACE_INITIALIZED", &workspace)?;
    Ok(genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::RETENTION_DELETION)
        == Some(&object!(1)))
}
pub(super) fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !enabled(c, p)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// The portable ordinary-workflow format has no retention history decoder.
/// Verified installation alone adds no loss semantics. Pins, deletion history,
/// and unknown retention meanings must not silently disappear from an export.
/// Inventory both sides independently, at the saved cut and in its operation.
pub(super) fn archive_scope(c: &Connection, p: &OperationalProfile, cut: i64) -> Result<(), Error> {
    let unsupported: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE sequence<=?1 AND kind GLOB 'RETENTION_*' AND kind!='RETENTION_BLOB_STATE') OR EXISTS(SELECT 1 FROM read_projection_versions WHERE valid_from<=?1 AND projection_name GLOB 'retention*' AND (projection_name!='retention-v1' OR projection_version!='RETENTION_BLOB_STATE'))",
        [cut], |r| r.get(0),
    ).map_err(db_error)?;
    if unsupported {
        return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
    }
    let mut deletion_history = false;
    retention::visit_ids(
        c,
        p,
        "SELECT id FROM (SELECT entity_id AS id FROM facts WHERE kind='RETENTION_BLOB_STATE' AND sequence<=?2 UNION SELECT entity_key AS id FROM read_projection_versions WHERE projection_name='retention-v1' AND projection_version='RETENTION_BLOB_STATE' AND valid_from<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
        cut,
        |id| {
            require(c, p)?;
            // Authenticate selected fact/projection before interpreting absence.
            blob(c, p, id, cut)?.ok_or(Error("CORRUPT_STORE"))?;
            // A later reinstall must not hide orphan superseded projections.
            // Visit each version from either side, under the existing SQL meter.
            let mut statement = c.prepare("SELECT sequence FROM (SELECT sequence FROM facts WHERE kind='RETENTION_BLOB_STATE' AND entity_id=?1 AND sequence<=?2 UNION SELECT valid_from AS sequence FROM read_projection_versions WHERE projection_name='retention-v1' AND projection_version='RETENTION_BLOB_STATE' AND entity_key=?1 AND valid_from<=?2) ORDER BY sequence LIMIT ?3").map_err(db_error)?;
            let cap = i64::try_from(p.query_rows)
                .map_err(|_| Error("RESOURCE_LIMIT"))?
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let mut rows = statement.query(params![id, cut, cap]).map_err(db_error)?;
            let mut count = 0;
            while let Some(row) = rows.next().map_err(db_error)? {
                count += 1;
                if count > p.query_rows {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                read_operation::step(c, std::mem::size_of::<i64>())?;
                let sequence: i64 = row.get(0).map_err(db_error)?;
                // load/blob selects the latest fact at a cut. Independently
                // require this exact version, never an earlier valid pair.
                let exact: bool = c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM facts WHERE sequence=?1 AND kind=?2 AND entity_id=?3)",
                    params![sequence, BLOB, id], |r| r.get(0),
                ).map_err(db_error)?;
                if !exact {
                    return Err(Error("CORRUPT_STORE"));
                }
                let state = blob(c, p, id, sequence)?.ok_or(Error("CORRUPT_STORE"))?;
                if state.availability != BlobAvailability::AvailableVerified {
                    deletion_history = true;
                }
            }
            Ok(())
        },
    )?;
    // Authenticate the complete bounded inventory before classifying known
    // history: an intact earlier deletion cannot mask a later orphan version.
    if deletion_history {
        return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
    }
    Ok(())
}

/// Native backups retain this history, unlike ordinary portable archives.
/// Discover both sides and authenticate every version, including superseded
/// installations. Return only the selected copied-cut states, never GC roots.
pub(super) fn backup_states(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
) -> Result<Vec<BlobState>, Error> {
    let unknown: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM facts WHERE sequence<=?1 AND kind GLOB 'RETENTION_*' AND kind NOT IN ('RETENTION_BLOB_STATE','RETENTION_PIN_STATE')) OR EXISTS(SELECT 1 FROM read_projection_versions WHERE valid_from<=?1 AND projection_name GLOB 'retention*' AND (projection_name!='retention-v1' OR projection_version NOT IN ('RETENTION_BLOB_STATE','RETENTION_PIN_STATE')))",
        [cut], |r| r.get(0),
    ).map_err(db_error)?;
    if unknown {
        return Err(Error("UNSUPPORTED_BACKUP_SCOPE"));
    }
    let mut states = Vec::new();
    let mut required = false;
    for kind in [BLOB, PIN] {
        let mut query = c.prepare("SELECT entity_id,sequence FROM facts WHERE kind=?1 AND sequence<=?2 UNION SELECT entity_key,valid_from FROM read_projection_versions WHERE projection_name='retention-v1' AND projection_version=?1 AND valid_from<=?2 ORDER BY 1,2").map_err(db_error)?;
        let mut rows = query.query(params![kind, cut]).map_err(db_error)?;
        let mut count = 0usize;
        let mut previous = String::new();
        while let Some(row) = rows.next().map_err(db_error)? {
            read_operation::step(c, 1)?;
            count += 1;
            if count > p.query_rows {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let key = row
                .get_ref(0)
                .map_err(db_error)?
                .as_str()
                .map_err(|_| Error("CORRUPT_STORE"))?;
            if key.len() > 256 {
                return Err(Error("CORRUPT_STORE"));
            }
            if !required {
                require(c, p)?;
                required = true;
            }
            let sequence: i64 = row.get(1).map_err(db_error)?;
            let exact: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE sequence=?1 AND kind=?2 AND entity_id=?3)", params![sequence,kind,key], |r| r.get(0)).map_err(db_error)?;
            if !exact {
                return Err(Error("CORRUPT_STORE"));
            }
            // Independently derive interval ends from facts, not another index
            // row that could itself be an orphan or have an incorrect birth.
            let interval: bool = c.query_row("SELECT valid_to IS (SELECT min(sequence) FROM facts WHERE kind=?1 AND entity_id=?2 AND sequence>?3 AND sequence<=?4) FROM read_projection_versions WHERE projection_name='retention-v1' AND projection_version=?1 AND entity_key=?2 AND valid_from=?3", params![kind,key,sequence,cut], |r| r.get(0)).optional().map_err(db_error)?.unwrap_or(false);
            if !interval {
                return Err(Error("CORRUPT_STORE"));
            }
            if kind == BLOB {
                let state = blob(c, p, key, sequence)?.ok_or(Error("CORRUPT_STORE"))?;
                if previous != key {
                    if states.len() >= backup::entry_limit(p)? {
                        return Err(Error("RESOURCE_LIMIT"));
                    }
                    read_operation::native_owned_memory(c, 4096)?;
                    states.push(state);
                } else {
                    *states.last_mut().ok_or(Error("CORRUPT_STORE"))? = state;
                }
            } else {
                let body = load(c, p, PIN, key, sequence)?.ok_or(Error("CORRUPT_STORE"))?;
                read_operation::copy_value(c, p, &body["value"], 0)?;
                let pin: retention::PinState = serde_json::from_value(body["value"].clone())
                    .map_err(|_| Error("CORRUPT_STORE"))?;
                if retention::pin_key(&pin.root, p)? != key {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
            previous.clear();
            // One bounded raw copy, not a JSON tree/string serialization.
            // key is already restricted to 256 bytes above.
            read_operation::step(c, key.len())?;
            read_operation::native_owned_memory(c, key.len() * 4 + 256)?;
            previous.push_str(key);
        }
    }
    Ok(states)
}

/// Read the selected immutable fact and independently require exactly its index
/// version. Missing projection is corruption, never an absent/unpinned object.
pub(super) fn load(
    c: &Connection,
    p: &OperationalProfile,
    kind: &str,
    key: &str,
    cut: i64,
) -> Result<Option<Value>, Error> {
    Ok(load_sized(c, p, kind, key, cut)?.map(|(body, _)| body))
}

fn load_sized(
    c: &Connection,
    p: &OperationalProfile,
    kind: &str,
    key: &str,
    cut: i64,
) -> Result<Option<(Value, usize)>, Error> {
    read_operation::step(c, key.len() + 1)?;
    let sequence: Option<i64> = c
        .query_row(
            "SELECT max(sequence) FROM facts WHERE entity_id=?1 AND kind=?2 AND sequence<=?3",
            params![key, kind, cut],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let mut query = c.prepare("SELECT valid_from,length(body) FROM read_projection_versions WHERE projection_name=?1 AND projection_version=?2 AND entity_key=?3 AND valid_from<=?4 AND (valid_to IS NULL OR valid_to>?4) ORDER BY valid_from LIMIT 2").map_err(db_error)?;
    let mut rows = query
        .query(params![PROJECTION, kind, key, cut])
        .map_err(db_error)?;
    let indexed = if let Some(row) = rows.next().map_err(db_error)? {
        let n: i64 = row.get(1).map_err(db_error)?;
        if n < 0 || n as u64 > p.limits.bytes as u64 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Some(row.get::<_, i64>(0).map_err(db_error)?)
    } else {
        None
    };
    if rows.next().map_err(db_error)?.is_some() || sequence != indexed {
        return Err(Error("CORRUPT_STORE"));
    }
    let Some(sequence) = sequence else {
        return Ok(None);
    };
    let body = file_outputs::read_fact(c, p, sequence, kind, key)?;
    let encoded = canonical(&body, p)?;
    let valid: bool = c.query_row("SELECT body=?4 AND body_digest=?5 AND tombstone=0 FROM read_projection_versions WHERE projection_name=?1 AND projection_version=?2 AND entity_key=?3 AND valid_from=?6", params![PROJECTION,kind,key,encoded,identity::blob_digest(&encoded),sequence], |r| r.get(0)).map_err(db_error)?;
    // Body and digest of the exact selected row are authenticated together above.
    if !valid
        || body["profile_id"] != p.profile_id
        || body["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let current = stamp(c)?;
    if body["incarnation"] != current.incarnation
        || body["owner_generation"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_none_or(|n| n < 1 || n > current.generation)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    exact_fields(
        body.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &[
            "value",
            "profile_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ],
    )?;
    Ok(Some((body, encoded.len())))
}

pub(super) fn blob(
    c: &Connection,
    p: &OperationalProfile,
    digest: &str,
    cut: i64,
) -> Result<Option<BlobState>, Error> {
    artifacts::object_name(digest)?;
    load_sized(c, p, BLOB, digest, cut)?
        .map(|(body, bytes)| {
            exact_fields(
                body["value"].as_object().ok_or(Error("CORRUPT_STORE"))?,
                &["digest", "availability", "file", "launch_id", "deletion"],
            )?;
            // Borrow the fixed typed state instead of cloning a JSON tree.
            // Reserve the same 128x owned envelope before deserialization;
            // retain the 24x work charge for strings actually copied.
            read_operation::native_owned_memory(
                c,
                bytes
                    .checked_mul(128)
                    .and_then(|n| n.checked_add(4096))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            read_operation::step(c, bytes)?;
            for field in ["digest", "launch_id", "deletion"] {
                if let Some(text) = body["value"][field].as_str() {
                    read_operation::copy_text_bytes(c, text)?;
                }
            }
            let state =
                BlobState::deserialize(&body["value"]).map_err(|_| Error("CORRUPT_STORE"))?;
            valid_intent(&state.launch_id)?;
            if let Some(confirmation) = &state.deletion {
                artifacts::object_name(confirmation)?;
            }
            if state.digest != digest
                || (state.availability == BlobAvailability::AvailableVerified)
                    != state.deletion.is_none()
            {
                return Err(Error("CORRUPT_STORE"));
            }
            Ok(state)
        })
        .transpose()
}

pub(super) fn check_available(
    c: &Connection,
    p: &OperationalProfile,
    digest: &str,
) -> Result<(), Error> {
    if !enabled(c, p)? {
        return Ok(());
    }
    match blob(c, p, digest, publication::cut(c)?)? {
        Some(state) if state.availability == BlobAvailability::AvailableVerified => Ok(()),
        Some(_) => Err(Error("ARTIFACT_UNAVAILABLE")),
        None => Err(Error("ARTIFACT_UNREGISTERED")),
    }
}

/// One fact/index/workspace update under the already held native writer.
pub(super) fn append(
    c: &Connection,
    root: &Root,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    kind: &str,
    key: &str,
    value: &Value,
) -> Result<Value, Error> {
    require(c, p)?;
    admit_write(root, c, p)?;
    let tx = c.unchecked_transaction().map_err(db_error)?;
    if stamp(&tx)? != *owner {
        return Err(Error("STALE_OWNER"));
    }
    let sequence = publication::cut(&tx)?
        .checked_add(1)
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let body = object!({"value":value,"profile_id":p.profile_id,"incarnation":owner.incarnation,"owner_generation":owner.generation.to_string(),"committed_sequence":sequence.to_string()});
    let bytes = write_canonical(&body, p)?;
    let mut current = state(&tx)?;
    current["last_sequence"] = sequence.to_string().into();
    let needed = bytes
        .len()
        .checked_mul(2)
        .and_then(|n| n.checked_add(canonical(&current, p).ok()?.len()))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if needed > p.limit("transaction_batch_bytes")? || p.limit("transaction_batch_events")? < 1 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    fact(&tx, sequence, owner, key, kind, &body, p)?;
    tx.execute("UPDATE read_projection_versions SET valid_to=?4 WHERE projection_name=?1 AND projection_version=?2 AND entity_key=?3 AND valid_to IS NULL",params![PROJECTION,kind,key,sequence]).map_err(db_error)?;
    tx.execute(
        "INSERT INTO read_projection_versions VALUES(?1,?2,?3,?4,NULL,0,?5,?6)",
        params![
            PROJECTION,
            kind,
            key,
            sequence,
            bytes,
            identity::blob_digest(&bytes)
        ],
    )
    .map_err(db_error)?;
    tx.execute(
        "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
        [sequence],
    )
    .map_err(db_error)?;
    projection(&tx, "workspace", sequence, &current, p)?;
    tx.commit().map_err(db_error)?;
    Ok(body)
}

pub(super) fn installed(
    store: &Store<'_>,
    digest: &str,
    file: &File,
    launch: &str,
) -> Result<(), Error> {
    if !enabled(&store.connection, store.profile)? {
        return Ok(());
    }
    if blob(
        &store.connection,
        store.profile,
        digest,
        publication::cut(&store.connection)?,
    )?
    .is_some_and(|s| s.availability == BlobAvailability::Deleting)
    {
        return Err(Error("DELETION_PENDING"));
    }
    store.artifact_owner()?;
    let value = BlobState {
        digest: digest.into(),
        availability: BlobAvailability::AvailableVerified,
        file: FileIdentity::observe(file)?,
        launch_id: launch.into(),
        deletion: None,
    };
    append(
        &store.connection,
        &store.root,
        store.profile,
        &store.stamp,
        BLOB,
        digest,
        &serde_json::to_value(value).map_err(|_| Error("ENCODE_FAILED"))?,
    )?;
    Ok(())
}

/// A restarted ordinary writer cannot add new roots beneath an interrupted
/// deleting intent. Only the explicitly confirmed recovery route can finish it.
pub(super) fn reject_pending(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    if !enabled(c, p)? {
        return Ok(());
    }
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let cut = publication::cut(c)?;
    let result = retention::visit_ids(
        c,
        p,
        "SELECT id FROM (SELECT entity_id AS id FROM facts WHERE kind='RETENTION_BLOB_STATE' AND sequence<=?2 UNION SELECT entity_key AS id FROM read_projection_versions WHERE projection_name='retention-v1' AND projection_version='RETENTION_BLOB_STATE' AND valid_from<=?2) WHERE id>=?1 ORDER BY id LIMIT ?3",
        cut,
        |id| {
            if blob(c, p, id, cut)?
                .ok_or(Error("CORRUPT_STORE"))?
                .availability
                == BlobAvailability::Deleting
            {
                return Err(Error("DELETION_PENDING"));
            }
            Ok(())
        },
    );
    operation.finish(c, result)
}
