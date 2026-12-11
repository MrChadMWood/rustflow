//! Two-batch packing and exact detached layout reads. A layout has no batch
//! ACK or catalog generation authority.

use super::*;
use parquet::column::writer::ColumnCloseResult;
use serde::{Deserialize, Serialize};

const LAYOUT_FORMAT: &str = "rustflow.native-history-layout.v1";
#[cfg(test)]
const FIXTURE_LAYOUT_FORMAT: &str = "rustflow.native-history-layout-fixture.v1";
const MAX_LAYOUT_BYTES: u64 = 256 * 1024;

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

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Layout {
    format: String,
    data: ObjectPin,
    groups: [PackedGroup; 2],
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

#[cfg(test)]
pub(crate) fn valid_layout_pin(reference: &ObjectPin) -> bool {
    check_pin(reference, MAX_LAYOUT_BYTES, layout_path).is_ok()
}

pub(crate) fn ordered_acks(pins: &[ObjectPin; 2]) -> io::Result<[(String, &ObjectPin); 2]> {
    let [first, second] = pins
        .each_ref()
        .map(|pin| manifest_batch_id(pin).map(|batch| (batch, pin)));
    let mut ordered = [first?, second?];
    ordered.sort_by(|a, b| a.0.cmp(&b.0));
    if ordered[0].0 == ordered[1].0 {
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

fn valid_inputs([first, second]: &[OutcomeBatch; 2]) -> bool {
    first.is_valid()
        && second.is_valid()
        && first.manifest.is_some()
        && second.manifest.is_some()
        && first.source.namespace == second.source.namespace
        && first.batch_id < second.batch_id
        && !first.events.iter().any(|event| {
            second
                .events
                .binary_search_by(|other| other.event_id.cmp(&event.event_id))
                .is_ok()
        })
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
        batches: &[OutcomeBatch; 2],
        finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<PackedHistoryReferences, E> {
        self.pack(batches, LAYOUT_FORMAT, finalize)
    }

    fn pack<E: From<io::Error>>(
        &self,
        batches: &[OutcomeBatch; 2],
        format: &str,
        mut finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<PackedHistoryReferences, E> {
        if !valid_inputs(batches) {
            return Err(invalid().into());
        }
        let mut bytes = Vec::new();
        let (first, second) = (|| -> io::Result<_> {
            let schema = parse_message_type(SCHEMA).map_err(|_| invalid())?;
            let mut writer = SerializedFileWriter::new(
                &mut bytes,
                Arc::new(schema),
                Arc::new(WriterProperties::builder().build()),
            )
            .map_err(|_| invalid())?;
            let first = self.pack_group(&mut writer, 0, &batches[0])?;
            let second = self.pack_group(&mut writer, 1, &batches[1])?;
            writer.close().map_err(|_| invalid())?;
            Ok((first, second))
        })()?;
        if !(1..=MAX_PARQUET_BYTES).contains(&(bytes.len() as u64)) {
            return Err(invalid().into());
        }
        let path = BatchManifest::parquet_path(&blob_digest(&bytes)).ok_or_else(invalid)?;
        let layout = Layout {
            format: format.into(),
            data: pin(&path, &bytes),
            groups: [first, second],
        };
        self.install_checked(&path, &bytes, &mut finalize)?;
        self.verify_file(&layout.data)?;
        // Durably name the packed object before installing a reference to it.
        self.0.sync_all()?;
        let acks = batches
            .each_ref()
            .map(|batch| batch.manifest.as_ref().expect("validated ACK"));
        check_sql_rows(&self.read_layout_rows(&layout, acks, format)?, batches)?;
        let bytes = serde_json::to_vec(&layout).map_err(|_| invalid())?;
        let path = layout_path(&blob_digest(&bytes)).ok_or_else(invalid)?;
        let reference = pin(&path, &bytes);
        check_pin(&reference, MAX_LAYOUT_BYTES, layout_path)?;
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
        if !valid_inputs(batches) {
            return Err(invalid());
        }
        let acks = batches
            .each_ref()
            .map(|batch| batch.manifest.as_ref().expect("validated ACK"));
        let rows = self.read_pack(reference, acks, FIXTURE_LAYOUT_FORMAT)?;
        check_sql_rows(&rows, batches)?;
        Ok(rows.map(|group| group.events))
    }

    /// Read the trusted stock layout and compare both embedded original
    /// manifests to independently retained ACK pins. The layout pin is the
    /// caller's evidence that the pack was produced from the original rows.
    /// No original files, native database or catalog are opened.
    pub fn read_pinned_pack(
        &self,
        reference: &ObjectPin,
        acks: &[ObjectPin; 2],
    ) -> io::Result<[PackedHistoryBatch; 2]> {
        let ordered = ordered_acks(acks)?;
        self.read_pack(reference, ordered.map(|(_, pin)| pin), LAYOUT_FORMAT)
    }

    fn read_pack(
        &self,
        reference: &ObjectPin,
        acks: [&ObjectPin; 2],
        format: &str,
    ) -> io::Result<[PackedHistoryBatch; 2]> {
        check_pin(reference, MAX_LAYOUT_BYTES, layout_path)?;
        let bytes = self.read_pinned(reference)?;
        let layout = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        self.read_layout_rows(&layout, acks, format)
    }

    fn read_layout_rows(
        &self,
        layout: &Layout,
        acks: [&ObjectPin; 2],
        format: &str,
    ) -> io::Result<[PackedHistoryBatch; 2]> {
        if layout.format != format {
            return Err(invalid());
        }
        // V1 assigns groups by batch ID order. Require both one-to-one
        // bindings before scanning, with the exact ACK and its membership.
        let manifest = |index: usize| {
            let mapping = &layout.groups[index];
            if mapping.row_group != index || &mapping.manifest != acks[index] {
                return Err(invalid());
            }
            BatchManifest::decode_pinned(acks[index], mapping.manifest_bytes.as_bytes())
                .filter(|manifest| manifest.member_ids.len() == mapping.row_count)
                .ok_or_else(invalid)
        };
        let [first, second] = [manifest(0)?, manifest(1)?];
        if first.namespace != second.namespace
            || first.batch_id >= second.batch_id
            || first
                .member_ids
                .iter()
                .any(|id| second.member_ids.binary_search(id).is_ok())
        {
            return Err(invalid());
        }
        check_pin(&layout.data, MAX_PARQUET_BYTES, BatchManifest::parquet_path)?;
        let data = Bytes::from(self.read_pinned(&layout.data)?);
        let size = data.len() as u64;
        let reader = SerializedFileReader::new(data).map_err(|_| invalid())?;
        if reader.num_row_groups() != layout.groups.len()
            || reader.metadata().file_metadata().schema()
                != &parse_message_type(SCHEMA).map_err(|_| invalid())?
            || reader.metadata().file_metadata().num_rows()
                != (first.member_ids.len() + second.member_ids.len()) as i64
        {
            return Err(invalid());
        }

        let read_group = |index, manifest: BatchManifest| {
            let group = reader.get_row_group(index).map_err(|_| invalid())?;
            let events = read_group_rows(group.as_ref(), manifest.member_ids.len(), size)
                .map_err(|_| invalid())?;
            verify_manifest_rows(&manifest, &events)?;
            Ok::<_, io::Error>(PackedHistoryBatch { manifest, events })
        };
        Ok([read_group(0, first)?, read_group(1, second)?])
    }
}

fn check_sql_rows(rows: &[PackedHistoryBatch; 2], batches: &[OutcomeBatch; 2]) -> io::Result<()> {
    if rows
        .iter()
        .zip(batches)
        .any(|(group, batch)| group.events != batch.events)
    {
        return Err(invalid());
    }
    Ok(())
}
