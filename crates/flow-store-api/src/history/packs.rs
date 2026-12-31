//! Compaction generations of the outcome history dataset over
//! `history_pack` and `history_pack_member` (format 221), written once for
//! both SQL backends (`PROTOCOLS.md` section 5, "Readers and compaction").
//!
//! ```text
//! unpacked ──► pack 2–4 batches into new files ──► publish_pack
//!  acknowledged   (outside the store: verified      the next generation, only
//!  outcome batches  against each batch's pin)        if the generation is still
//!  not yet packed                                    the one read and every
//!                                                    member still unpacked
//! ```
//!
//! Generation `G` of the dataset is every pack with a generation up to `G`:
//! a batch packed at or below `G` is read from its pack, any other
//! acknowledged batch from its original files. A reader pins one generation;
//! a later generation never changes what an earlier one names, and nothing
//! here deletes a file, so the original batch files a pinned reader or an
//! export recovery names stay in place. Batch identities and their
//! acknowledged manifest pins (`history_batch`) are never changed by a
//! pack: only acknowledged batches are packed, an open reservation never is.

use super::corrupt;
use crate::read::{Cells, Param, Session, Statement, deployment, render};
use crate::schema::Type;
use crate::{StoreError, StoreResult};
use flow_model::native_history::{BatchManifest, ObjectPin, OutcomeBatch};
use flow_model::native_task::valid_digest;

/// Lock key that serialises pack publication of one deployment.
const HISTORY_COMPACT_LOCK: &str = "rustflow/history-compact";
/// Fewest and most batches one pack holds (the layout's bound).
pub const MIN_PACK_BATCHES: usize = 2;
pub const MAX_PACK_BATCHES: usize = 4;

/// One acknowledged outcome batch and its manifest pin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcknowledgedBatch {
    pub batch: String,
    pub incarnation: String,
    pub reserved_at_ms: i64,
    pub manifest: ObjectPin,
}

/// One published pack: generation `generation` of the dataset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackRow {
    pub generation: i64,
    pub incarnation: String,
    pub layout: ObjectPin,
    pub parquet: ObjectPin,
    pub published_at_ms: i64,
    /// Its members, by batch id.
    pub batches: Vec<String>,
}

/// The file a pack layout with this digest is published as.
pub fn layout_file_name(sha256: &str) -> Option<String> {
    valid_digest(sha256).then(|| format!("layout-{}.json", &sha256[7..]))
}

fn statement(session: &dyn Session, sql: &str, columns: Vec<Type>) -> Statement {
    Statement {
        sql: render(&session.dialect(), sql),
        columns,
    }
}

fn size(value: i64) -> StoreResult<u64> {
    u64::try_from(value)
        .ok()
        .filter(|size| *size > 0)
        .ok_or_else(|| corrupt("pack file size"))
}

fn object(path: Option<String>, sha256: String, bytes: i64) -> StoreResult<ObjectPin> {
    Ok(ObjectPin {
        path: path.ok_or_else(|| corrupt("pack file digest"))?,
        sha256,
        size: size(bytes)?,
    })
}

const ACKNOWLEDGED: &str = "SELECT b.\"batch\", b.\"incarnation\", b.\"reserved_at_ms\",
        b.\"manifest_sha256\", b.\"manifest_size\" FROM @history_batch b";

fn acknowledged_rows(
    session: &mut dyn Session,
    tail: &str,
    params: &[Param<'_>],
) -> StoreResult<Vec<AcknowledgedBatch>> {
    let query = statement(
        session,
        &format!("{ACKNOWLEDGED} {tail}"),
        vec![Type::Text, Type::Text, Type::Int, Type::Text, Type::Int],
    );
    session
        .query(&query, params)?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            let batch = c.text()?;
            let incarnation = c.text()?;
            let reserved_at_ms = c.int()?;
            let sha256 = c.text()?;
            let manifest = object(OutcomeBatch::manifest_path(&batch), sha256, c.int()?)?;
            Ok(AcknowledgedBatch {
                batch,
                incarnation,
                reserved_at_ms,
                manifest,
            })
        })
        .collect()
}

/// The dataset's current generation: the greatest published pack, or 0.
pub fn generation(session: &mut dyn Session) -> StoreResult<i64> {
    deployment(session)?;
    let query = statement(
        session,
        "SELECT coalesce(max(\"generation\"), 0) FROM @history_pack",
        vec![Type::Int],
    );
    let row = session
        .query(&query, &[])?
        .pop()
        .ok_or_else(|| corrupt("pack generation"))?;
    Cells::new(row).int()
}

/// At most `limit` acknowledged outcome batches no pack holds, oldest
/// reservation first.
pub fn unpacked(session: &mut dyn Session, limit: usize) -> StoreResult<Vec<AcknowledgedBatch>> {
    deployment(session)?;
    let limit = i64::try_from(limit).map_err(|_| corrupt("pack limit"))?;
    acknowledged_rows(
        session,
        "WHERE b.\"manifest_sha256\" IS NOT NULL AND NOT EXISTS
           (SELECT 1 FROM @history_pack_member m WHERE m.\"batch\" = b.\"batch\")
         ORDER BY b.\"reserved_at_ms\", b.\"batch\" LIMIT ?1",
        &[Param::Int(limit)],
    )
}

/// One page of at most `limit` acknowledged outcome batches after batch
/// `after`, by batch id.
pub fn acknowledged(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: usize,
) -> StoreResult<Vec<AcknowledgedBatch>> {
    deployment(session)?;
    let limit = i64::try_from(limit).map_err(|_| corrupt("page limit"))?;
    acknowledged_rows(
        session,
        "WHERE b.\"manifest_sha256\" IS NOT NULL AND b.\"batch\" > ?1
         ORDER BY b.\"batch\" LIMIT ?2",
        &[Param::Text(after.unwrap_or("")), Param::Int(limit)],
    )
}

/// The acknowledged batch `batch`, or `None` while it is open or unknown.
pub fn acknowledged_batch(
    session: &mut dyn Session,
    batch: &str,
) -> StoreResult<Option<AcknowledgedBatch>> {
    Ok(acknowledged_rows(
        session,
        "WHERE b.\"manifest_sha256\" IS NOT NULL AND b.\"batch\" = ?1",
        &[Param::Text(batch)],
    )?
    .pop())
}

/// The open (reserved, unacknowledged) outcome batch, if any.
pub fn open_batch(session: &mut dyn Session) -> StoreResult<Option<String>> {
    let query = statement(
        session,
        "SELECT \"batch\" FROM @history_batch WHERE \"manifest_sha256\" IS NULL
         ORDER BY \"batch\" LIMIT 1",
        vec![Type::Text],
    );
    session
        .query(&query, &[])?
        .pop()
        .map(|row| Cells::new(row).text())
        .transpose()
}

/// The pack holding `batch` in generation `through`: published at or
/// below it.
pub fn pack_of(
    session: &mut dyn Session,
    batch: &str,
    through: i64,
) -> StoreResult<Option<PackRow>> {
    let query = statement(
        session,
        "SELECT m.\"generation\" FROM @history_pack_member m
         WHERE m.\"batch\" = ?1 AND m.\"generation\" <= ?2",
        vec![Type::Int],
    );
    let Some(row) = session
        .query(&query, &[Param::Text(batch), Param::Int(through)])?
        .pop()
    else {
        return Ok(None);
    };
    let generation = Cells::new(row).int()?;
    pack(session, generation).map(Some)
}

/// Published pack `generation`.
pub fn pack(session: &mut dyn Session, generation: i64) -> StoreResult<PackRow> {
    let query = statement(
        session,
        "SELECT \"incarnation\", \"layout_sha256\", \"layout_size\", \"parquet_sha256\",
                \"parquet_size\", \"published_at_ms\"
         FROM @history_pack WHERE \"generation\" = ?1",
        vec![
            Type::Text,
            Type::Text,
            Type::Int,
            Type::Text,
            Type::Int,
            Type::Int,
        ],
    );
    let row = session
        .query(&query, &[Param::Int(generation)])?
        .pop()
        .ok_or_else(|| corrupt("pack member names no pack"))?;
    let mut c = Cells::new(row);
    let incarnation = c.text()?;
    let layout_sha = c.text()?;
    let layout = object(layout_file_name(&layout_sha), layout_sha, c.int()?)?;
    let parquet_sha = c.text()?;
    let parquet = object(
        BatchManifest::parquet_path(&parquet_sha),
        parquet_sha,
        c.int()?,
    )?;
    let published_at_ms = c.int()?;
    let members = statement(
        session,
        "SELECT \"batch\" FROM @history_pack_member WHERE \"generation\" = ?1 ORDER BY \"batch\"",
        vec![Type::Text],
    );
    let batches = session
        .query(&members, &[Param::Int(generation)])?
        .into_iter()
        .map(|row| Cells::new(row).text())
        .collect::<StoreResult<Vec<_>>>()?;
    if !(MIN_PACK_BATCHES..=MAX_PACK_BATCHES).contains(&batches.len()) {
        return Err(corrupt("pack member count"));
    }
    Ok(PackRow {
        generation,
        incarnation,
        layout,
        parquet,
        published_at_ms,
        batches,
    })
}

fn conflict(what: &str) -> StoreError {
    StoreError::Conflict(format!("history pack {what}"))
}

/// In a write session: publish one pack of `members` (their layout and
/// Parquet file already in place and verified) as generation
/// `expected + 1`. Refused with a conflict unless the current generation
/// is still `expected` and every member is still acknowledged with the same
/// manifest pin and unpacked. Returns the new generation.
pub fn publish_pack(
    session: &mut dyn Session,
    expected: i64,
    layout: &ObjectPin,
    parquet: &ObjectPin,
    members: &[AcknowledgedBatch],
) -> StoreResult<i64> {
    let deployment = deployment(session)?;
    session.exclusive(HISTORY_COMPACT_LOCK)?;
    if !(MIN_PACK_BATCHES..=MAX_PACK_BATCHES).contains(&members.len())
        || layout_file_name(&layout.sha256).as_ref() != Some(&layout.path)
        || BatchManifest::parquet_path(&parquet.sha256).as_ref() != Some(&parquet.path)
    {
        return Err(corrupt("pack publication"));
    }
    let mut ids: Vec<&str> = members.iter().map(|m| m.batch.as_str()).collect();
    ids.sort_unstable();
    ids.dedup();
    if ids.len() != members.len() {
        return Err(corrupt("pack names a batch twice"));
    }
    if generation(session)? != expected {
        return Err(conflict("generation moved"));
    }
    let member = statement(
        session,
        "SELECT \"generation\" FROM @history_pack_member WHERE \"batch\" = ?1",
        vec![Type::Int],
    );
    for wanted in members {
        if acknowledged_batch(session, &wanted.batch)?.as_ref() != Some(wanted) {
            return Err(conflict("member is not acknowledged with this pin"));
        }
        if !session
            .query(&member, &[Param::Text(&wanted.batch)])?
            .is_empty()
        {
            return Err(conflict("member is already packed"));
        }
    }
    let next = expected + 1;
    let now = session.now_ms()?;
    let dialect = session.dialect();
    let bytes = |pin: &ObjectPin| i64::try_from(pin.size).map_err(|_| corrupt("pack file size"));
    session.execute(
        &render(
            &dialect,
            "INSERT INTO @history_pack (\"generation\", \"incarnation\", \"layout_sha256\",
               \"layout_size\", \"parquet_sha256\", \"parquet_size\", \"published_at_ms\")
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        ),
        &[
            Param::Int(next),
            Param::Text(&deployment.incarnation),
            Param::Text(&layout.sha256),
            Param::Int(bytes(layout)?),
            Param::Text(&parquet.sha256),
            Param::Int(bytes(parquet)?),
            Param::Int(now),
        ],
    )?;
    let insert = render(
        &dialect,
        "INSERT INTO @history_pack_member (\"batch\", \"generation\") VALUES (?1, ?2)",
    );
    for id in ids {
        session.execute(&insert, &[Param::Text(id), Param::Int(next)])?;
    }
    Ok(next)
}
