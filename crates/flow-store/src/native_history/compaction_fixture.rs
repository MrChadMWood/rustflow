//! Test-only two-file packing and pinned layout reopen, with no batch ACK or
//! generation authority.

use super::*;
use flow_model::{
    native_history::OutcomeEvent,
    native_task::{InvocationId, valid_digest},
};
use parquet::column::writer::ColumnCloseResult;
use serde::{Deserialize, Serialize};

const LAYOUT_FORMAT: &str = "rustflow.native-history-layout-fixture.v1";
const MAX_LAYOUT_BYTES: u64 = 256 * 1024;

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

pub(crate) fn valid_layout_pin(reference: &ObjectPin) -> bool {
    check_pin(reference, MAX_LAYOUT_BYTES, layout_path).is_ok()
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
    pub(crate) fn pack_two<E: From<io::Error>>(
        &self,
        batches: &[OutcomeBatch; 2],
        mut finalize: impl FnMut(&dyn Fn() -> io::Result<()>) -> Result<(), E>,
    ) -> Result<ObjectPin, E> {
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
            format: LAYOUT_FORMAT.into(),
            data: pin(&path, &bytes),
            groups: [first, second],
        };
        self.install_checked(&path, &bytes, &mut finalize)?;
        self.verify_file(&layout.data)?;
        // Durably name the packed object before installing a reference to it.
        self.0.sync_all()?;
        self.read_layout_rows(&layout, batches)?;
        let bytes = serde_json::to_vec(&layout).map_err(|_| invalid())?;
        let path = layout_path(&blob_digest(&bytes)).ok_or_else(invalid)?;
        let reference = pin(&path, &bytes);
        check_pin(&reference, MAX_LAYOUT_BYTES, layout_path)?;
        self.install_checked(&path, &bytes, &mut finalize)?;
        self.verify_file(&reference)?;
        self.0.sync_all()?;
        Ok(reference)
    }

    fn pack_group(
        &self,
        writer: &mut SerializedFileWriter<&mut Vec<u8>>,
        row_group: usize,
        batch: &OutcomeBatch,
    ) -> io::Result<PackedGroup> {
        let (manifest_bytes, original) = self.read_batch_objects(batch)?.ok_or_else(invalid)?;
        let file = self.verify_file(&original.parquet)?;
        // Use the exporter’s full v1 schema and row check before copying any
        // column chunks. A matching file hash alone is insufficient.
        verify_rows(file.try_clone()?, batch).map_err(|_| invalid())?;
        let input = SerializedFileReader::new(file.try_clone()?).map_err(|_| invalid())?;
        let metadata = input.metadata().row_group(0);
        let mut group = writer.next_row_group().map_err(|_| invalid())?;
        for column in metadata.columns() {
            group
                .append_column(
                    &file,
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
            manifest: original.manifest,
            manifest_bytes: String::from_utf8(manifest_bytes).map_err(|_| invalid())?,
        })
    }

    /// Reopen exactly the checked publication pin supplied by the caller.
    /// The original trusted SQL batches are independent of the layout; no
    /// original Parquet, original manifest file or catalog lookup is needed.
    pub(crate) fn read_packed(
        &self,
        reference: &ObjectPin,
        batches: &[OutcomeBatch; 2],
    ) -> io::Result<[Vec<OutcomeEvent>; 2]> {
        check_pin(reference, MAX_LAYOUT_BYTES, layout_path)?;
        let (_, bytes) = self.read_pinned(reference)?;
        let layout = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        self.read_layout_rows(&layout, batches)
    }

    fn read_pinned(&self, expected: &ObjectPin) -> io::Result<(File, Vec<u8>)> {
        let (file, bytes) = self
            .read_file(&expected.path, expected.size)?
            .ok_or_else(invalid)?;
        if pin(&expected.path, &bytes) != *expected {
            return Err(invalid());
        }
        Ok((file, bytes))
    }

    fn read_layout_rows(
        &self,
        layout: &Layout,
        batches: &[OutcomeBatch; 2],
    ) -> io::Result<[Vec<OutcomeEvent>; 2]> {
        if layout.format != LAYOUT_FORMAT || !valid_inputs(batches) {
            return Err(invalid());
        }
        // V1 assigns groups by batch ID order. Require both one-to-one
        // bindings before scanning, with the exact ACK and its membership.
        for (index, (mapping, batch)) in layout.groups.iter().zip(batches).enumerate() {
            if mapping.row_group != index
                || mapping.row_count != batch.events.len()
                || batch.manifest.as_ref() != Some(&mapping.manifest)
                || !BatchManifest::decode_pinned(
                    &mapping.manifest,
                    mapping.manifest_bytes.as_bytes(),
                )
                .is_some_and(|manifest| manifest.matches(batch))
            {
                return Err(invalid());
            }
        }
        check_pin(&layout.data, MAX_PARQUET_BYTES, BatchManifest::parquet_path)?;
        let (file, _) = self.read_pinned(&layout.data)?;
        let reader = SerializedFileReader::new(file).map_err(|_| invalid())?;
        if reader.num_row_groups() != layout.groups.len()
            || reader.metadata().file_metadata().schema()
                != &parse_message_type(SCHEMA).map_err(|_| invalid())?
            || reader.metadata().file_metadata().num_rows()
                != batches.iter().map(|b| b.events.len() as i64).sum::<i64>()
        {
            return Err(invalid());
        }

        let mut result = [Vec::new(), Vec::new()];
        for ((mapping, batch), events) in layout.groups.iter().zip(batches).zip(&mut result) {
            let group = reader
                .get_row_group(mapping.row_group)
                .map_err(|_| invalid())?;
            if group.metadata().num_rows() != mapping.row_count as i64 {
                return Err(invalid());
            }
            let mut rows = group.get_row_iter(None).map_err(|_| invalid())?;
            for expected in &batch.events {
                let row = rows.next().ok_or_else(invalid)?.map_err(|_| invalid())?;
                let event = (|| -> parquet::errors::Result<_> {
                    Ok(OutcomeEvent {
                        event_id: row.get_string(0)?.clone(),
                        invocation: InvocationId {
                            run: row.get_string(1)?.clone(),
                            revision: row.get_string(2)?.clone(),
                            task: row.get_string(3)?.clone(),
                        },
                        epoch: row.get_long(4)?,
                        succeeded: row.get_bool(5)?,
                        outcome_digest: row.get_string(6)?.clone(),
                    })
                })()
                .map_err(|_| invalid())?;
                if &event != expected {
                    return Err(invalid());
                }
                events.push(event);
            }
            if rows.next().is_some() {
                return Err(invalid());
            }
        }
        Ok(result)
    }
}
