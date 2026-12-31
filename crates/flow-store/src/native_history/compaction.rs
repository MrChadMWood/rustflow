//! Bounded batch packing and exact detached layout reads. A layout has no batch
//! ACK or catalog generation authority.

use super::*;
use parquet::column::writer::ColumnCloseResult;
use rustix::fs::{FileType, Stat};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

const LAYOUT_FORMAT: &str = "rustflow.native-history-layout.v1";
#[cfg(test)]
const FIXTURE_LAYOUT_FORMAT: &str = "rustflow.native-history-layout-fixture.v1";
const MAX_LAYOUT_BYTES: u64 = 256 * 1024;
const MAX_PACKED_PARQUET_BYTES: u64 = 1024 * 1024;
pub const MAX_PACK_BATCHES: usize = 4;

#[derive(Debug, PartialEq, Eq)]
pub struct PackedHistoryReferences {
    pub layout: ObjectPin,
    pub parquet: ObjectPin,
}

#[derive(Debug)]
pub struct PackedHistoryBatch {
    pub manifest: BatchManifest,
    pub events: Vec<OutcomeEvent>,
}

/// Local proof for a pack whose bytes were verified outside the native
/// writer fence. Keep both files open so an inode cannot be recycled.
pub(crate) struct PackedFileProof {
    layout: FileProof,
    parquet: FileProof,
    data: ObjectPin,
}

impl PackedFileProof {
    pub(crate) fn parquet_pin(&self) -> &ObjectPin {
        &self.data
    }
    pub(crate) fn revalidate(&self, archive: &HistoryArchive) -> io::Result<()> {
        self.layout.revalidate(archive)?;
        self.parquet.revalidate(archive)
    }
}

struct FileProof {
    file: File,
    path: String,
    stat: Stat,
}

impl FileProof {
    fn revalidate(&self, archive: &HistoryArchive) -> io::Result<()> {
        if !self.matches(&fs::fstat(&self.file)?)
            || !self.matches(&fs::statat(
                &archive.0,
                self.path.as_str(),
                AtFlags::SYMLINK_NOFOLLOW,
            )?)
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn matches(&self, current: &Stat) -> bool {
        let expected = &self.stat;
        expected.st_dev == current.st_dev
            && expected.st_ino == current.st_ino
            && expected.st_size == current.st_size
            && expected.st_mode == current.st_mode
            && expected.st_uid == current.st_uid
            && (expected.st_mtime, expected.st_mtime_nsec)
                == (current.st_mtime, current.st_mtime_nsec)
            && (expected.st_ctime, expected.st_ctime_nsec)
                == (current.st_ctime, current.st_ctime_nsec)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Layout {
    format: String,
    data: ObjectPin,
    groups: Vec<PackedGroup>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PackedGroup {
    row_group: usize,
    row_count: usize,
    manifest: ObjectPin,
    // Keep the exact ACKed bytes (not a reserialization). They bind the
    // namespace, reservation incarnation, batch ID, IDs and original data
    // pin without requiring the scan to open any of the original files.
    manifest_bytes: String,
}

pub(crate) fn layout_path(digest: &str) -> Option<String> {
    valid_digest(digest).then(|| format!("layout-{}.json", &digest[7..]))
}

pub(crate) fn valid_layout_pin(reference: &ObjectPin) -> bool {
    check_pin(reference, MAX_LAYOUT_BYTES, layout_path).is_ok()
}

pub fn ordered_acks(pins: &[ObjectPin]) -> io::Result<Vec<(String, &ObjectPin)>> {
    if !(2..=MAX_PACK_BATCHES).contains(&pins.len()) {
        return Err(invalid());
    }
    let mut ordered = pins
        .iter()
        .map(|pin| manifest_batch_id(pin).map(|batch| (batch, pin)))
        .collect::<io::Result<Vec<_>>>()?;
    ordered.sort_by(|a, b| a.0.cmp(&b.0));
    if ordered.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(invalid());
    }
    Ok(ordered)
}

fn check_pin(expected: &ObjectPin, max: u64, path: fn(&str) -> Option<String>) -> io::Result<()> {
    if !(1..=max).contains(&expected.size)
        || path(&expected.sha256).as_ref() != Some(&expected.path)
    {
        return Err(invalid());
    }
    Ok(())
}

fn batch_acks(batches: &[OutcomeBatch]) -> io::Result<Vec<&ObjectPin>> {
    if !(2..=MAX_PACK_BATCHES).contains(&batches.len()) {
        return Err(invalid());
    }
    batches
        .iter()
        .map(|batch| {
            batch
                .manifest
                .as_ref()
                .filter(|_| batch.is_valid())
                .ok_or_else(invalid)
        })
        .collect()
}

impl HistoryArchive {
    #[cfg(test)]
    pub(crate) fn pack_two<E: From<io::Error>>(
        &self,
        batches: &[OutcomeBatch; 2],
        finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<ObjectPin, E> {
        self.pack(batches, FIXTURE_LAYOUT_FORMAT, finalize)
            .map(|p| p.layout)
    }

    pub(crate) fn pack_enrolled<E: From<io::Error>>(
        &self,
        batches: &[OutcomeBatch],
        finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<PackedHistoryReferences, E> {
        self.pack(batches, LAYOUT_FORMAT, finalize)
    }

    /// Pack 2 to [`MAX_PACK_BATCHES`] acknowledged batches (in any order;
    /// packed in batch-ID order) of an unmanaged archive into one Parquet
    /// file and its layout, each verified against the batches' acknowledged
    /// pins and rows before it is linked, never replacing a file. The same
    /// batches always give the same bytes, so a pack stopped after either
    /// link is completed by the next one. `linked` is called after each
    /// link: 1 for the Parquet file, 2 for the layout. Deletes nothing.
    pub fn pack_acknowledged(
        &self,
        batches: &[OutcomeBatch],
        mut linked: impl FnMut(usize),
    ) -> io::Result<PackedHistoryReferences> {
        #[cfg(target_os = "linux")]
        let _unmanaged = self.unmanaged_writer()?;
        let mut ordered = batches.to_vec();
        ordered.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
        let mut links = 0;
        self.pack(&ordered, LAYOUT_FORMAT, |link| {
            link()?;
            links += 1;
            linked(links);
            Ok::<(), io::Error>(())
        })
    }

    /// The acknowledged batch `batch_id` read from its original files and
    /// checked against its acknowledged manifest pin `ack`: the pin
    /// authenticates the bytes, whose members must give the batch ID.
    pub fn read_acknowledged_batch(
        &self,
        batch_id: &str,
        ack: &ObjectPin,
    ) -> io::Result<OutcomeBatch> {
        let (manifest, events) = self.read_pinned_batch(ack)?;
        let batch = OutcomeBatch {
            batch_id: manifest.batch_id,
            source: Deployment {
                namespace: manifest.namespace,
                incarnation: manifest.reserved_incarnation,
            },
            events,
            manifest: Some(ack.clone()),
        };
        if batch.batch_id != batch_id || !batch.is_valid() {
            return Err(invalid());
        }
        Ok(batch)
    }

    fn pack<E: From<io::Error>>(
        &self,
        batches: &[OutcomeBatch],
        format: &str,
        mut finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<PackedHistoryReferences, E> {
        let acks = batch_acks(batches)?;
        let mut bytes = Vec::new();
        let groups = (|| -> io::Result<_> {
            let schema = parse_message_type(SCHEMA).map_err(|_| invalid())?;
            let mut writer = SerializedFileWriter::new(
                &mut bytes,
                Arc::new(schema),
                Arc::new(WriterProperties::builder().build()),
            )
            .map_err(|_| invalid())?;
            let groups = batches
                .iter()
                .enumerate()
                .map(|(index, batch)| self.pack_group(&mut writer, index, batch))
                .collect::<io::Result<Vec<_>>>()?;
            writer.close().map_err(|_| invalid())?;
            Ok(groups)
        })()?;
        let data = Bytes::from(bytes);
        let path = BatchManifest::parquet_path(&blob_digest(&data)).ok_or_else(invalid)?;
        let layout = Layout {
            format: format.into(),
            data: pin(&path, &data),
            groups,
        };
        check_pin(
            &layout.data,
            MAX_PACKED_PARQUET_BYTES,
            BatchManifest::parquet_path,
        )?;
        let bytes = serde_json::to_vec(&layout).map_err(|_| invalid())?;
        let path = layout_path(&blob_digest(&bytes)).ok_or_else(invalid)?;
        let reference = pin(&path, &bytes);
        check_pin(&reference, MAX_LAYOUT_BYTES, layout_path)?;
        check_sql_rows(&layout.read_rows(&acks, format, data.clone())?, batches)?;
        self.install_checked(&layout.data.path, &data, &mut finalize)?;
        self.verify_file(&layout.data)?;
        // Durably name the packed object before installing a reference to it.
        self.0.sync_all()?;
        self.install_checked(&path, &bytes, &mut finalize)?;
        self.verify_file(&reference)?;
        self.0.sync_all()?;
        Ok(PackedHistoryReferences {
            layout: reference,
            parquet: layout.data,
        })
    }

    fn pack_group(
        &self,
        writer: &mut SerializedFileWriter<&mut Vec<u8>>,
        row_group: usize,
        batch: &OutcomeBatch,
    ) -> io::Result<PackedGroup> {
        let manifest_pin = batch.manifest.as_ref().ok_or_else(invalid)?;
        let manifest_bytes = self.read_pinned(manifest_pin)?;
        let manifest = BatchManifest::decode_pinned(manifest_pin, &manifest_bytes)
            .filter(|manifest| manifest.matches(batch))
            .ok_or_else(invalid)?;
        let data = Bytes::from(self.read_pinned(&manifest.parquet)?);
        // Use the exporter’s full v1 schema and row check before copying any
        // column chunks. A matching file hash alone is insufficient.
        if read_rows(data.clone(), batch.events.len()).map_err(|_| invalid())? != batch.events {
            return Err(invalid());
        }
        let input = SerializedFileReader::new(data.clone()).map_err(|_| invalid())?;
        let metadata = input.metadata().row_group(0);
        let mut group = writer.next_row_group().map_err(|_| invalid())?;
        for column in metadata.columns() {
            group
                .append_column(
                    &data,
                    ColumnCloseResult {
                        bytes_written: column.compressed_size() as u64,
                        rows_written: metadata.num_rows() as u64,
                        metadata: column.clone(),
                        bloom_filter: None,
                        column_index: None,
                        offset_index: None,
                    },
                )
                .map_err(|_| invalid())?;
        }
        group.close().map_err(|_| invalid())?;
        Ok(PackedGroup {
            row_group,
            row_count: batch.events.len(),
            manifest: manifest_pin.clone(),
            manifest_bytes: String::from_utf8(manifest_bytes).map_err(|_| invalid())?,
        })
    }

    /// Reopen exactly the checked publication pin supplied by the caller.
    /// The original trusted SQL batches are independent of the layout; no
    /// original Parquet, original manifest file or catalog lookup is needed.
    #[cfg(test)]
    pub(crate) fn read_packed(
        &self,
        reference: &ObjectPin,
        batches: &[OutcomeBatch; 2],
    ) -> io::Result<[Vec<OutcomeEvent>; 2]> {
        self.read_fixture_pack(reference, batches)
            .map(|(rows, _)| rows)
    }

    #[cfg(test)]
    pub(crate) fn read_fixture_pack(
        &self,
        reference: &ObjectPin,
        batches: &[OutcomeBatch; 2],
    ) -> io::Result<([Vec<OutcomeEvent>; 2], PackedFileProof)> {
        let acks = batch_acks(batches)?;
        let (rows, proof) = self.read_pack(reference, &acks, FIXTURE_LAYOUT_FORMAT)?;
        check_sql_rows(&rows, batches)?;
        let [first, second]: [_; 2] = rows.try_into().map_err(|_| invalid())?;
        Ok(([first.events, second.events], proof))
    }

    /// Read the trusted stock layout and compare all embedded original
    /// manifests to independently retained ACK pins. The layout pin is the
    /// caller's evidence that the pack was produced from the original rows.
    /// No original files, native database or catalog are opened.
    pub fn read_pinned_pack(
        &self,
        reference: &ObjectPin,
        acks: &[ObjectPin],
    ) -> io::Result<Vec<PackedHistoryBatch>> {
        self.read_pinned_pack_with_proof(reference, acks)
            .map(|(rows, _)| rows)
    }

    pub(crate) fn read_pinned_pack_with_proof(
        &self,
        reference: &ObjectPin,
        acks: &[ObjectPin],
    ) -> io::Result<(Vec<PackedHistoryBatch>, PackedFileProof)> {
        let ordered: Vec<_> = ordered_acks(acks)?
            .into_iter()
            .map(|(_, pin)| pin)
            .collect();
        self.read_pack(reference, &ordered, LAYOUT_FORMAT)
    }

    pub(crate) fn read_acknowledged_pack(
        &self,
        reference: &ObjectPin,
        batches: &[OutcomeBatch],
    ) -> io::Result<(Vec<Vec<OutcomeEvent>>, PackedFileProof)> {
        let acks = batch_acks(batches)?;
        let (groups, proof) = self.read_pack(reference, &acks, LAYOUT_FORMAT)?;
        check_sql_rows(&groups, batches)?;
        Ok((
            groups.into_iter().map(|group| group.events).collect(),
            proof,
        ))
    }

    fn read_pack(
        &self,
        reference: &ObjectPin,
        acks: &[&ObjectPin],
        format: &str,
    ) -> io::Result<(Vec<PackedHistoryBatch>, PackedFileProof)> {
        check_pin(reference, MAX_LAYOUT_BYTES, layout_path)?;
        let (bytes, layout_proof) = self.read_pack_object(reference)?;
        let layout: Layout = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        check_pin(
            &layout.data,
            MAX_PACKED_PARQUET_BYTES,
            BatchManifest::parquet_path,
        )?;
        let (data, parquet) = self.read_pack_object(&layout.data)?;
        let rows = layout.read_rows(acks, format, Bytes::from(data))?;
        let proof = PackedFileProof {
            layout: layout_proof,
            parquet,
            data: layout.data,
        };
        proof.revalidate(self)?;
        Ok((rows, proof))
    }

    fn read_pack_object(&self, expected: &ObjectPin) -> io::Result<(Vec<u8>, FileProof)> {
        let file = self.open_file(&expected.path)?.ok_or_else(invalid)?;
        let stat = fs::fstat(&file)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
            || u64::try_from(stat.st_size).ok() != Some(expected.size)
        {
            return Err(invalid());
        }
        let mut bytes = Vec::new();
        (&file).take(expected.size + 1).read_to_end(&mut bytes)?;
        if pin(&expected.path, &bytes) != *expected {
            return Err(invalid());
        }
        Ok((
            bytes,
            FileProof {
                file,
                path: expected.path.clone(),
                stat,
            },
        ))
    }
}

impl Layout {
    fn read_rows(
        &self,
        acks: &[&ObjectPin],
        format: &str,
        data: Bytes,
    ) -> io::Result<Vec<PackedHistoryBatch>> {
        if self.format != format || self.groups.len() != acks.len() {
            return Err(invalid());
        }
        // V1 assigns groups by batch ID order. Validate every exact ACK and
        // the disjoint original memberships before scanning any rows.
        let manifests = self
            .groups
            .iter()
            .zip(acks)
            .enumerate()
            .map(|(index, (mapping, ack))| {
                if mapping.row_group != index || &mapping.manifest != *ack {
                    return Err(invalid());
                }
                BatchManifest::decode_pinned(ack, mapping.manifest_bytes.as_bytes())
                    .filter(|manifest| manifest.member_ids.len() == mapping.row_count)
                    .ok_or_else(invalid)
            })
            .collect::<io::Result<Vec<_>>>()?;
        let mut seen = HashSet::new();
        for (index, manifest) in manifests.iter().enumerate() {
            if (index > 0
                && (manifest.namespace != manifests[0].namespace
                    || manifest.batch_id <= manifests[index - 1].batch_id))
                || manifest.member_ids.iter().any(|id| !seen.insert(id))
            {
                return Err(invalid());
            }
        }
        let count: usize = manifests
            .iter()
            .map(|manifest| manifest.member_ids.len())
            .sum();
        let size = data.len() as u64;
        let reader = SerializedFileReader::new(data).map_err(|_| invalid())?;
        if reader.num_row_groups() != manifests.len()
            || reader.metadata().file_metadata().schema()
                != &parse_message_type(SCHEMA).map_err(|_| invalid())?
            || reader.metadata().file_metadata().num_rows() != count as i64
        {
            return Err(invalid());
        }

        manifests
            .into_iter()
            .enumerate()
            .map(|(index, manifest)| {
                let group = reader.get_row_group(index).map_err(|_| invalid())?;
                let events = read_group_rows(group.as_ref(), manifest.member_ids.len(), size)
                    .map_err(|_| invalid())?;
                verify_manifest_rows(&manifest, &events)?;
                Ok::<_, io::Error>(PackedHistoryBatch { manifest, events })
            })
            .collect()
    }
}

fn check_sql_rows(rows: &[PackedHistoryBatch], batches: &[OutcomeBatch]) -> io::Result<()> {
    if rows.len() != batches.len()
        || rows
            .iter()
            .zip(batches)
            .any(|(group, batch)| !group.manifest.matches(batch) || group.events != batch.events)
    {
        return Err(invalid());
    }
    Ok(())
}
